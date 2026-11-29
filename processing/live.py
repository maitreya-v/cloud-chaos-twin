"""Bounded live OTLP/Kafka -> Spark microbatches -> atomic Parquet commits.

This is a capture-window identity, not attribution of all shared Collector data
to an individual shopping request. Native source timestamps remain unchanged.
"""
import argparse
import json
from pathlib import Path
import shutil
import time

from ingestion.contract import TOPICS,SIGNALS,envelope,digest
from processing.normalize import normalize
from processing.replay import SCHEMAS,CONNECTOR
from processing.live_features import build_features, SERVICE_SCHEMA, EDGE_SCHEMA


def parse_live(row,run,seen_ms):
    value=json.loads(row.value)
    signal=next((k for k,v in TOPICS.items() if v==row.topic),None)
    if signal is None:raise ValueError('Unsupported live topic')
    if 'schema_version' not in value:
        value=envelope(run,signal,value,False,None)
    if value['run_id']!=run or value['synthetic'] is not False:
        raise ValueError('Live capture identity or provenance mismatch')
    for table,record in normalize(value,row.broker_ms,row.topic):
        record.update(kafka_topic=row.topic,kafka_partition=row.partition,kafka_offset=row.offset,
                      batch_seen_ms=seen_ms,available_ms=max(record['available_ms'],seen_ms))
        yield table,record


def percentile(values,fraction):
    import math
    return sorted(values)[max(0,math.ceil(len(values)*fraction)-1)] if values else None


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--bootstrap',required=True);p.add_argument('--run-id',required=True)
    p.add_argument('--output',type=Path,required=True);a=p.parse_args()
    from pyspark.sql import SparkSession,functions as F
    import pyarrow.parquet as pq
    root=a.output.resolve();root.mkdir(parents=True,exist_ok=True)
    settings={'bootstrap':a.bootstrap,'run_id':a.run_id,'schema':'live-2.0','connector':CONNECTOR}
    config=root/'settings.json'
    if config.exists() and json.loads(config.read_text())!=settings:raise ValueError('Checkpoint settings differ')
    config.write_text(json.dumps(settings,indent=2)+'\n')
    spark=(SparkSession.builder.master('local[2]').appName('CCTLiveCapture')
        .config('spark.jars.packages',CONNECTOR).config('spark.sql.session.timeZone','UTC')
        .config('spark.sql.shuffle.partitions','2').config('spark.ui.enabled','false').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    known = {}
    all_spans = []
    for path in sorted(root.glob('batch-*/spans')):
        all_spans.extend(pq.read_table(path).to_pylist())
    for table in SCHEMAS:
        for path in root.glob('batch-*/'+table):
            for row in pq.read_table(path).to_pylist():
                known[table,row['identity']] = row['content_hash']
    def batch(raw,batch_id):
        rows = raw.collect()
        if not rows:return
        started=time.time_ns()//1000000
        directory=root/f'batch-{batch_id:06d}'
        groups = {}
        for row in rows:
            if row.timestampType != 1:raise ValueError('Kafka source is not LogAppendTime')
            groups.setdefault((row.topic,row.partition),[]).append(row.offset)
        offsets = [{'topic':t,'partition':p,'lo':min(v),'hi':max(v),'count':len(v)}
                   for (t,p),v in sorted(groups.items())]
        fingerprint=digest(offsets)
        if directory.exists():
            receipt=json.loads((directory/'receipt.json').read_text())
            if receipt['offset_sha256']!=fingerprint:raise ValueError('Committed batch offset range changed')
            return
        staging=root/f'.batch-{batch_id:06d}.staging'
        if staging.exists():shutil.rmtree(staging)
        staging.mkdir()
        normalized = {table:[] for table in SCHEMAS}
        pending = {}; duplicates = {table:0 for table in SCHEMAS}
        for row in rows:
            for table, record in parse_live(row,a.run_id,started):
                key=table,record['identity']
                prior=pending.get(key,known.get(key))
                if prior is not None:
                    if prior!=record['content_hash']:raise ValueError('Conflicting telemetry identity')
                    duplicates[table]+=1
                    continue
                pending[key]=record['content_hash'];normalized[table].append(record)
        if len(known)+len(pending)>500000:raise ValueError('Bounded capture state limit exceeded')
        raw.coalesce(1).write.mode('errorifexists').parquet(str(staging/'raw'))
        for table,schema in SCHEMAS.items():
            extended=schema+', kafka_topic string, kafka_partition integer, kafka_offset long, batch_seen_ms long'
            spark.createDataFrame(normalized[table],extended).coalesce(1).write.mode('errorifexists').parquet(str(staging/table))
        candidate_spans=all_spans+normalized['spans']
        feature_input_ms=time.time_ns()//1000000
        features=build_features(candidate_spans,feature_input_ms)
        for table,schema in [('service_windows',SERVICE_SCHEMA),('edge_windows',EDGE_SCHEMA)]:
            spark.createDataFrame(features[table],schema).coalesce(1).write.mode('errorifexists').parquet(str(staging/table))
        staging.rename(directory)
        committed=time.time_ns()//1000000
        delays={}
        for table,records in normalized.items():
            points=[(committed-r['event_ns']/1000000,committed-r['broker_ms']) for r in records]
            delays[table]={'samples':len(points),'event_to_commit_p50_ms':percentile([r[0] for r in points],.5),
                'event_to_commit_p95_ms':percentile([r[0] for r in points],.95),
                'broker_to_commit_p50_ms':percentile([r[1] for r in points],.5),
                'broker_to_commit_p95_ms':percentile([r[1] for r in points],.95),
                'negative_event_delay_count':sum(r[0]<0 for r in points)}
        receipt={'batch_id':batch_id,'started_ms':started,'persisted_ms':committed,'offsets':offsets,
            'offset_sha256':fingerprint,'raw_messages':len(rows),'counts':{t:len(v) for t,v in normalized.items()},
            'duplicates_removed':duplicates,'delays':delays,'feature_counts':{t:len(v) for t,v in features.items()},
            'feature_input_ms':feature_input_ms,
            'availability_rule':'Parquet consumers must use max(row.available_ms, batch receipt persisted_ms)',
            'scope':'live capture-window OTLP; revisable feature snapshots include shared Collector background activity',
            'historical_live_forecast_valid':False}
        (directory/'receipt.json').write_text(json.dumps(receipt,indent=2)+'\n')
        known.update(pending);all_spans.extend(normalized['spans'])
        print(json.dumps({'batch_id':batch_id,'counts':receipt['counts'],'persisted_ms':committed}),flush=True)
    stream=(spark.readStream.format('kafka').option('kafka.bootstrap.servers',a.bootstrap)
        .option('subscribe',','.join(TOPICS.values())).option('startingOffsets','earliest')
        .option('failOnDataLoss','true').option('maxOffsetsPerTrigger','256').load()
        .select('topic','partition','offset','timestampType',F.col('value').cast('string').alias('value'),
                F.unix_millis('timestamp').alias('broker_ms')))
    query=stream.writeStream.foreachBatch(batch).option('checkpointLocation',str(root/'checkpoint')).trigger(processingTime='5 seconds').start()
    (root/'READY').write_text(str(time.time_ns()//1000000))
    try:
        while not (root/'STOP').exists():
            if query.exception():raise query.exception()
            time.sleep(.5)
        query.processAllAvailable()
        if query.exception():raise query.exception()
    finally:query.stop();spark.stop()


if __name__=='__main__':main()
