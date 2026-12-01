"""Join committed native spans with an independently produced coverage record.

The coverage producer must perform the proxy/counter reconciliation. This file
does not turn an unreviewed sampled window into complete telemetry. The record
digest binds its inputs; it is not a cryptographic identity/signature claim.
"""
from collections import defaultdict
import importlib.util
import math
from pathlib import Path

from ingestion.contract import digest

PATH=Path(__file__).resolve().parents[1]/'CCT-10-Merul-Handoff-2026-11-26/join_windows.py'
SPEC=importlib.util.spec_from_file_location('certified_pod_join',PATH)
JOIN=importlib.util.module_from_spec(SPEC);SPEC.loader.exec_module(JOIN)


def make_certificate(run,end,pairs,windows,pods,external_parents,verified_at_ms,counter_snapshot):
    if end%5000 or not end<=verified_at_ms<end+5000:raise ValueError('Coverage record missed its current window')
    if not windows or any(r['run_id']!=run or r['end_ms']!=end or r['complete'] is not True for r in windows):
        raise ValueError('Independent window review is incomplete')
    current=[p for p in pairs if (end-5000)*1000<=p['native_end_us']<end*1000]
    traces={p['trace_id'] for p in current}
    roster=[{k:p[k] for k in ('service','trace_id','span_id','native_start_us','native_end_us',
        'native_duration_us','error')} for p in pairs if p['trace_id'] in traces]
    if len(roster)!=len({(p['trace_id'],p['span_id']) for p in roster}):raise ValueError('Duplicate independent server identity')
    by_service=defaultdict(list)
    for p in current:by_service[p['service']].append(p)
    for row in windows:
        values=by_service[row['service']]
        durations=sorted(p['native_duration_us']/1000 for p in values)
        if (len(values)!=row['requests'] or sum(p['error'] for p in values)!=row['errors'] or not durations
            or durations[math.ceil(.95*len(durations))-1]!=row['p95_ms']):
            raise ValueError('Independent identity roster and reviewed counts differ')
    value={'schema_version':'1.0','run_id':run,'end_ms':end,'verified_at_ms':verified_at_ms,
        'source':'independent Envoy ledger/HCM reconciliation plus fresh pod samples',
        'counter_snapshot_sha256':digest(counter_snapshot),'window_rows':windows,'pod_samples':pods,
        'native_servers':sorted(roster,key=lambda p:(p['trace_id'],p['span_id'])),
        'external_parents':{t:external_parents[t] for t in sorted(traces)}}
    return dict(value,record_sha256=digest(value))


def canonical_server(row,run):
    # Jaeger's JSON projection truncates start and duration to microseconds.
    # Preserve the original nanoseconds in raw Parquet; use the same existing
    # representation for the frozen health calibration and comparison.
    start=row['start_ns']//1000;duration=(row['end_ns']-row['start_ns'])//1000
    return {'run_id':run,'synthetic':False,'trace_id':row['trace_id'],'span_id':row['span_id'],
        'parent_span_id':row['parent_span_id'],'service':row['service'],'kind':'SERVER',
        'operation':row['operation'],'start_ns':start*1000,'end_ns':(start+duration)*1000,
        'event_ns':(start+duration)*1000,'duration_ms':duration/1000,'error':row['error'],
        'available_ms':row['available_ms']}


def certify(spans,record,capture_id,cutoff_ms,record_observed_ms):
    payload={k:v for k,v in record.items() if k!='record_sha256'}
    if record.get('record_sha256')!=digest(payload):raise ValueError('Coverage record content changed')
    if not record['verified_at_ms']<=record_observed_ms<=cutoff_ms:
        raise ValueError('Coverage was not available at cutoff')
    end=record['end_ms'];run=record['run_id']
    if cutoff_ms//5000*5000!=end:raise ValueError('Coverage record is stale for the prediction cutoff')
    expected={(r['trace_id'],r['span_id']):r for r in record['native_servers']}
    traces={t for t,_ in expected};raw={}
    for r in spans:
        if r['run_id']!=capture_id or r['trace_id'] not in traces or r['available_ms']>cutoff_ms or r['end_ns']>cutoff_ms*1000000:continue
        if r['synthetic'] is not False:raise ValueError('Synthetic data cannot satisfy live coverage')
        key=r['trace_id'],r['span_id']
        if key in raw and any(raw[key].get(k)!=r.get(k) for k in ('parent_span_id','service','kind','start_ns','end_ns','error')):
            raise ValueError('Conflicting persisted span identity')
        raw[key]=r
    found={k for k,r in raw.items() if r['kind']=='SERVER'}
    if found!=set(expected):raise ValueError('Committed server roster does not match independent coverage')
    projected=[]
    for key,proof in expected.items():
        row=canonical_server(raw[key],run)
        if (row['service']!=proof['service'] or row['start_ns']//1000!=proof['native_start_us']
            or row['end_ns']//1000!=proof['native_end_us'] or row['duration_ms']!=proof['native_duration_us']/1000
            or row['error']!=proof['error']):raise ValueError('Committed native span differs from independent pair')
        cursor=raw[key]['parent_span_id'];seen={key[1]};parent=None
        while cursor:
            if cursor in seen:raise ValueError('Cycle in committed trace ancestry')
            seen.add(cursor);ancestor=raw.get((key[0],cursor))
            if ancestor is None:
                if row['service']=='frontend' and cursor==record['external_parents'].get(key[0]):break
                raise ValueError('Committed trace ancestor is missing')
            if ancestor['kind']=='SERVER':parent=ancestor['span_id'];break
            cursor=ancestor['parent_span_id']
        row['parent_span_id']=parent;row['available_ms']=max(row['available_ms'],record_observed_ms)
        projected.append(row)
    grouped=defaultdict(list)
    for r in projected:
        if (end-5000)*1000000<=r['end_ns']<end*1000000:grouped[r['service']].append(r)
    native=[];proofs=[]
    for expected_row in record['window_rows']:
        service=expected_row['service'];values=grouped[service];durations=sorted(r['duration_ms'] for r in values)
        if not values:raise ValueError('A certified service has no committed records')
        row={'run_id':run,'service':service,'start_ms':end-5000,'end_ms':end,
            'requests':len(values),'errors':sum(r['error'] for r in values),
            'p95_ms':durations[math.ceil(.95*len(durations))-1],
            'available_ms':max(end,max(r['available_ms'] for r in values)),
            'ready':None,'restart_delta':None,'complete':False}
        if any(row[k]!=expected_row[k] for k in ('requests','errors','p95_ms')):
            raise ValueError('Persisted service aggregation differs from independent window')
        native.append(row)
        proofs.append({k:row[k] for k in ('run_id','service','start_ms','end_ms','requests','errors')})
        proofs[-1].update(duration_count=len(values),verified=True,records_reconciled=True,
            available_ms=record_observed_ms,independent_source=record['source'],
            evidence_ref=record['record_sha256'],reviewer='independent coverage producer; persisted native consumer')
    joined=JOIN.join(native,record['pod_samples'],proofs,run)
    if any(not r['complete'] for r in joined):raise ValueError('Fresh pod/coverage join did not close')
    return {'run_id':run,'window_rows':joined,'spans':projected,
        'coverage_record_sha256':record['record_sha256'],'source_capture_id':capture_id,
        'committed_input_sha256':digest(sorted(raw.values(),key=lambda r:(r['trace_id'],r['span_id'])))}
