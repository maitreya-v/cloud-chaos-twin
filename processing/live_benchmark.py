"""Bounded live pod gauges -> Kafka -> Spark Structured Streaming -> Parquet.

Uses read-only Kubernetes access. Event time is the local pod-list observation
time, not the time a pod changed state. No trace coverage or warning claim.
"""
import argparse
from collections import Counter
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import subprocess
import sys
import threading
import time

from ingestion.contract import TOPICS, canonical, digest, envelope
from ingestion.kafka_io import initialize, snapshot, write_new
from observability.signals import APP_COMPONENTS, pod_metrics
from processing.normalize import normalize
from processing.replay import CONNECTOR, SCHEMAS


def distribution(values):
    values = sorted(values)
    if not values:
        return dict(n=0, min_ms=None, median_ms=None, p95_ms=None, max_ms=None)
    return dict(n=len(values), min_ms=values[0],
                median_ms=(values[(len(values)-1)//2]+values[len(values)//2])/2,
                p95_ms=values[math.ceil(.95*len(values))-1], max_ms=values[-1])


def gauge_envelopes(pods, observed_ns, run_id):
    selected = [p for p in pods if p['metadata'].get('labels', {}).get('app') in APP_COMPONENTS]
    counts = Counter(p['metadata']['labels']['app'] for p in selected)
    if set(counts) != APP_COMPONENTS or any(n != 1 for n in counts.values()):
        raise ValueError('Expected exactly one pod for each of the eleven application components')
    result = []
    for pod in selected:
        group = pod_metrics(pod, observed_ns, run_id)
        if len(group['scopeMetrics'][0]['metrics']) != 2:
            raise ValueError('Missing readiness or restart observation')
        result.append(envelope(run_id, 'metrics', {'resourceMetrics': [group]}, False, observed_ns))
    return result


def verify_records(expected, actual):
    """Reconcile every persisted identity/content, rejecting duplicates and substitution."""
    identities = [r['identity'] for r in actual]
    if len(identities) != len(set(identities)):
        raise ValueError('Duplicate persisted metric identities')
    base_fields = {'run_id', 'synthetic', 'broker_ms', 'source_observed_ns',
                   'identity', 'content_hash', 'available_ms'}
    for row in actual:
        content = {k: v for k, v in row.items() if k not in base_fields}
        if digest([row['synthetic'], content]) != row['content_hash']:
            raise ValueError('Persisted metric content does not match its hash')
    found = {r['identity']: r['content_hash'] for r in actual}
    if found != expected:
        raise ValueError('Persisted metrics differ from acknowledged source observations')


def run(args):
    from kafka import KafkaProducer
    import pyarrow.parquet as pq
    from pyspark.sql import SparkSession, functions as F

    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    started_ns = time.time_ns()
    receipt = dict(schema_version='1.0', run_id=args.run_id, passed=False, synthetic=False,
                   mode='live-pod-gauges-structured-streaming', started_ns=started_ns,
                   host=dict(os=platform.system(), architecture=platform.machine(),
                             python=platform.python_version(), cpu_count=os.cpu_count()),
                   samples_requested=args.samples, interval_seconds=args.interval,
                   trigger_seconds=args.trigger, historical_live_forecast_valid=False,
                   limits=['Pod gauges only; no application trace/log ingestion claim.',
                           'Event timestamps describe local API observations, not state-transition times.',
                           'Local broker and Spark; remote Kubernetes API over Tailscale.',
                           'Bounded low-volume run, not a maximum-throughput or fault experiment.',
                           'Readiness/restart gauges alone cannot establish complete health windows.'])
    root = Path(__file__).resolve().parents[1]
    receipt['source_revision'] = subprocess.check_output(
        ['git', 'rev-parse', 'HEAD'], cwd=root, text=True).strip()
    receipt['implementation_sha256'] = {
        name: hashlib.sha256((root/name).read_bytes()).hexdigest()
        for name in ('processing/live_benchmark.py', 'processing/normalize.py',
                     'observability/signals.py', 'ingestion/contract.py', 'ingestion/kafka_io.py')}
    stop = threading.Event()
    errors, expected, batches, polls, acknowledgements = [], {}, [], [], []
    spark = query = producer_thread = None
    try:
        initialize(args.bootstrap)
        before = snapshot(args.bootstrap)
        write_new(output/'starting-offsets.json', before)
        spark = (SparkSession.builder.appName('CloudChaosTwinLiveGauges').master('local[2]')
                 .config('spark.jars.packages', CONNECTOR)
                 .config('spark.jars.ivy', str(output/'ivy'))
                 .config('spark.sql.shuffle.partitions', '2')
                 .config('spark.ui.enabled', 'false').getOrCreate())
        spark.sparkContext.setLogLevel('WARN')
        source = (spark.readStream.format('kafka')
                  .option('kafka.bootstrap.servers', args.bootstrap)
                  .option('subscribe', TOPICS['metrics'])
                  .option('startingOffsets', json.dumps({TOPICS['metrics']: before['endingOffsets'][TOPICS['metrics']]}))
                  .option('failOnDataLoss', 'true').load()
                  .select('topic', 'partition', 'offset', 'timestampType',
                          F.col('value').cast('string').alias('value'),
                          F.unix_millis('timestamp').alias('broker_ms')))

        def commit(batch, batch_id):
            rows = batch.collect()
            if not rows:
                return
            target = output/'batches'/str(batch_id)
            if target.exists():
                raise ValueError('Unexpected repeated batch; retain this failed run and use a fresh output')
            normalized, offsets = [], []
            for row in rows:
                e = json.loads(row.value)
                if e['run_id'] != args.run_id or row.timestampType != 1:
                    raise ValueError('Foreign run or non-append Kafka timestamp in isolated interval')
                normalized.extend(r for table, r in normalize(e, row.broker_ms, row.topic) if table == 'metrics')
                offsets.append(dict(topic=row.topic, partition=row.partition, offset=row.offset))
            stage = output/'batches'/('.'+str(batch_id)+'.staging')
            spark.createDataFrame(normalized, SCHEMAS['metrics']).coalesce(1).write.mode('error').parquet(str(stage/'metrics'))
            # Publish data atomically before assigning the conservative visibility time.
            stage.rename(target)
            committed_ns = time.time_ns()
            detail = dict(batch_id=batch_id, committed_ns=committed_ns, messages=len(rows),
                          records=len(normalized), offsets=offsets,
                          observation_to_parquet_ms=[(committed_ns-r['event_ns'])/1e6 for r in normalized],
                          broker_to_parquet_ms=[committed_ns/1e6-r['broker_ms'] for r in normalized])
            write_new(target/'receipt.json', detail)
            batches.append(detail)
            print(json.dumps(dict(batch=batch_id, committed_records=len(normalized))), flush=True)

        def start_query():
            return (source.writeStream.foreachBatch(commit)
                    .option('checkpointLocation', str(output/'checkpoint'))
                    .trigger(processingTime=f'{args.trigger} seconds').start())

        query = start_query()

        def produce():
            producer = None
            try:
                producer = KafkaProducer(bootstrap_servers=args.bootstrap, acks='all', retries=5,
                                         max_in_flight_requests_per_connection=1)
                for i in range(args.samples):
                    if stop.is_set():
                        break
                    begin = time.time_ns()
                    command = ['kubectl', '--kubeconfig', str(args.kubeconfig), '--request-timeout=15s',
                               '-n', 'cct-app', 'get', 'pods', '-o', 'json']
                    if args.context:
                        command[3:3] = ['--context', args.context]
                    pods = json.loads(subprocess.check_output(command, text=True, timeout=20))['items']
                    observed = time.time_ns()
                    messages = gauge_envelopes(pods, observed, args.run_id)
                    polls.append(dict(sample=i, observed_ns=observed, api_read_ms=(observed-begin)/1e6))
                    for e in messages:
                        meta = producer.send(TOPICS['metrics'], key=args.run_id.encode(),
                                             value=canonical(e).encode()).get(timeout=30)
                        ack_ns = time.time_ns()
                        acknowledgements.append(dict(partition=meta.partition, offset=meta.offset,
                            observed_ns=observed, acknowledged_ns=ack_ns, broker_ms=meta.timestamp))
                        for _, r in normalize(e, meta.timestamp, TOPICS['metrics']):
                            if r['identity'] in expected:
                                raise ValueError('Repeated source observation identity')
                            expected[r['identity']] = r['content_hash']
                    stop.wait(max(0, args.interval-(time.time_ns()-begin)/1e9))
            except Exception as exc:
                errors.append(type(exc).__name__+': '+str(exc))
            finally:
                if producer:
                    producer.close(timeout=10)

        producer_thread = threading.Thread(target=produce, daemon=True)
        producer_thread.start()
        deadline = time.monotonic()+args.samples*(args.interval+20)+args.drain_timeout
        while True:
            if query.exception():
                raise RuntimeError(str(query.exception()))
            if errors:
                raise RuntimeError(errors[0])
            if not producer_thread.is_alive() and sum(b['records'] for b in batches) == len(expected):
                break
            if time.monotonic() > deadline:
                raise TimeoutError('Live collection or streaming drain exceeded its deadline')
            time.sleep(.2)
        query.stop()
        if len(polls) != args.samples or len(expected) != args.samples*22:
            raise ValueError('Incomplete bounded live sample')
        actual = [r for path in sorted((output/'batches').glob('*/metrics'))
                  for r in pq.read_table(path).to_pylist()]
        verify_records(expected, actual)
        consumed = {(v['partition'], v['offset']) for b in batches for v in b['offsets']}
        acknowledged = {(a['partition'], a['offset']) for a in acknowledgements}
        if consumed != acknowledged or sum(b['messages'] for b in batches) != len(acknowledged):
            raise ValueError('Acknowledged and consumed Kafka offsets differ')
        committed_count = len(batches)
        query = start_query()
        query.processAllAvailable()
        query.stop()
        if len(batches) != committed_count:
            raise ValueError('Checkpoint restart committed duplicate data')
        delays = [v for b in batches for v in b['observation_to_parquet_ms']]
        if min(delays) < 0:
            raise ValueError('Local clock moved backwards during measurement')
        receipt.update(passed=True, spark_version=spark.version, samples=len(polls),
            acknowledged_messages=len(acknowledgements), persisted_metrics=len(actual), batches=len(batches),
            exact_content_reconciliation=True, exact_offset_reconciliation=True, checkpoint_restart_no_duplicates=True,
            api_read_ms=distribution([p['api_read_ms'] for p in polls]),
            observation_to_ack_ms=distribution([(a['acknowledged_ns']-a['observed_ns'])/1e6 for a in acknowledgements]),
            observation_to_parquet_ms=distribution(delays),
            broker_to_parquet_ms=distribution([v for b in batches for v in b['broker_to_parquet_ms']]),
            collection_span_seconds=(polls[-1]['observed_ns']-polls[0]['observed_ns'])/1e9,
            services=sorted({r['service'] for r in actual}),
            content_sha256=hashlib.sha256(canonical(sorted(expected.items())).encode()).hexdigest())
    except Exception as exc:
        receipt['error'] = type(exc).__name__+': '+str(exc)
    finally:
        stop.set()
        if producer_thread:
            producer_thread.join(timeout=60)
        if query and query.isActive:
            query.stop()
        if spark:
            spark.stop()
        receipt['finished_ns'] = time.time_ns()
        write_new(output/'polls.json', polls)
        write_new(output/'acknowledgements.json', acknowledgements)
        write_new(output/'receipt.json', receipt)
    print(json.dumps(receipt, indent=2))
    return 0 if receipt['passed'] else 1


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('output', type=Path)
    p.add_argument('--kubeconfig', required=True, type=Path)
    p.add_argument('--context')
    p.add_argument('--run-id', required=True)
    p.add_argument('--bootstrap', default='localhost:9092')
    p.add_argument('--samples', type=int, default=30)
    p.add_argument('--interval', type=float, default=2)
    p.add_argument('--trigger', type=float, default=2)
    p.add_argument('--drain-timeout', type=float, default=180)
    a = p.parse_args()
    if a.samples < 2 or min(a.interval, a.trigger, a.drain_timeout) <= 0 or not a.run_id.strip():
        p.error('Use at least two observations and positive timing settings')
    os.environ['PYSPARK_PYTHON'] = sys.executable
    raise SystemExit(run(a))


if __name__ == '__main__':
    main()
