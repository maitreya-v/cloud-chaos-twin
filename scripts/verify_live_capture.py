#!/usr/bin/env python3
"""Independently reread raw offsets, normalized Parquet values and live windows."""
from collections import defaultdict
import hashlib
import json
import math
from pathlib import Path
import sys
from types import SimpleNamespace

ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT))
from ingestion.contract import digest
from processing.live import parse_live

METADATA={'run_id','synthetic','broker_ms','source_observed_ns','identity','content_hash','available_ms',
          'kafka_topic','kafka_partition','kafka_offset','batch_seen_ms'}


def content_matches(row):
    return digest([row['synthetic'],{k:v for k,v in row.items() if k not in METADATA}])==row['content_hash']


def verify(directory):
    import pyarrow.parquet as pq
    directory=Path(directory);receipt=json.loads((directory/'receipt.json').read_text())
    if not receipt['passed'] or receipt['restoration_errors']:raise ValueError('Capture has not passed and restored')
    stream=directory/'stream';expected={};actual={};offsets=set();all_spans=[]
    batches=sorted(stream.glob('batch-*/receipt.json'))
    for path in batches:
        batch=json.loads(path.read_text());folder=path.parent
        for raw in pq.read_table(folder/'raw').to_pylist():
            key=raw['topic'],raw['partition'],raw['offset']
            if key in offsets:raise ValueError('Repeated physical raw Kafka offset')
            offsets.add(key)
            for table,row in parse_live(SimpleNamespace(**raw),receipt['run_id'],batch['started_ms']):
                key=table,row['identity']
                if key in expected and expected[key]!=row['content_hash']:raise ValueError('Conflicting raw identity')
                expected[key]=row['content_hash']
        for table in ('spans','metrics','logs'):
            rows=pq.read_table(folder/table).to_pylist()
            for row in rows:
                key=table,row['identity']
                if key in actual:raise ValueError('Repeated normalized Parquet identity')
                if not content_matches(row):raise ValueError('Physical Parquet content hash mismatch')
                if row['available_ms']>batch['persisted_ms']:raise ValueError('Invalid publication availability')
                actual[key]=row['content_hash']
            if table=='spans':all_spans.extend(rows)
    if expected!=actual:raise ValueError('Raw source and persisted normalized identities differ')
    initial=json.loads((directory/'offsets.before.json').read_text())['endingOffsets']
    ending=json.loads((directory/'offsets.after.json').read_text())['endingOffsets']
    wanted={(topic,int(part),offset) for topic,parts in ending.items() for part,end in parts.items()
            for offset in range(initial[topic][part],end)}
    if wanted!=offsets:raise ValueError('Physical offsets differ from isolated broker interval')
    # Recompute service windows directly from persisted SERVER spans, separately
    # from the live feature builder. The last snapshot includes the full prefix.
    last=json.loads(batches[-1].read_text());groups=defaultdict(list)
    for row in all_spans:
        end=(row['event_ns']//5000000000+1)*5000
        if row['kind']=='SERVER' and end<=last['feature_input_ms']:
            groups[row['service'],end].append(row)
    service_rows=pq.read_table(batches[-1].parent/'service_windows').to_pylist()
    if len(service_rows)!=len(groups):raise ValueError('Service window roster mismatch')
    for row in service_rows:
        spans=groups[row['service'],row['end_ms']];values=sorted(r['duration_ms'] for r in spans)
        if (row['requests']!=len(spans) or row['errors']!=sum(r['error'] for r in spans)
            or row['p95_ms']!=values[math.ceil(.95*len(values))-1] or row['complete'] is not False):
            raise ValueError('Persisted service feature differs from source spans')
    traces=defaultdict(dict);edge_groups=defaultdict(list)
    for row in all_spans:traces[row['trace_id']][row['span_id']]=row
    for trace in traces.values():
        for row in trace.values():
            end=(row['event_ns']//5000000000+1)*5000
            if row['kind']!='SERVER' or end>last['feature_input_ms']:continue
            parent=row['parent_span_id'];visited={row['span_id']}
            while parent and parent in trace and parent not in visited:
                visited.add(parent);ancestor=trace[parent]
                if ancestor['kind']=='SERVER':
                    if ancestor['service']!=row['service']:
                        edge_groups[ancestor['service'],row['service'],end].append(row)
                    break
                parent=ancestor['parent_span_id']
    edge_rows=pq.read_table(batches[-1].parent/'edge_windows').to_pylist()
    if len(edge_rows)!=len(edge_groups):raise ValueError('Edge window roster mismatch')
    for row in edge_rows:
        spans=edge_groups[row['source'],row['target'],row['end_ms']]
        values=sorted(r['duration_ms'] for r in spans)
        if row['calls']!=len(spans) or row['errors']!=sum(r['error'] for r in spans) or row['p95_ms']!=values[math.ceil(.95*len(values))-1]:
            raise ValueError('Persisted edge feature differs from independent ancestry walk')
    result={'run_id':receipt['run_id'],'passed':True,'raw_offsets_verified':len(offsets),
        'normalized_identities_verified':len(actual),'physical_content_hashes_recomputed':len(actual),
        'final_service_windows_recomputed':len(service_rows),
        'final_edge_windows_recomputed':len(edge_rows),
        'source_receipt_sha256':hashlib.sha256((directory/'receipt.json').read_bytes()).hexdigest(),
        'scope':'All isolated Kafka offsets and normalized values; final observed service and edge windows, including independent ancestry traversal. Does not certify SDK-to-Collector completeness or live forecast accuracy.'}
    (directory/'independent-verification.json').write_text(json.dumps(result,indent=2)+'\n')
    return result


if __name__=='__main__':print(json.dumps(verify(Path(sys.argv[1])),indent=2))
