#!/usr/bin/env python3
"""Reconcile a restored packet-loss campaign and rebuild all six evaluations."""
import gzip
import argparse
import hashlib
import json
from pathlib import Path
import sys

ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT))
from analytics.campaign_compare import verify_evaluations,summarize_evaluations
from analytics.heldout_validation import reference_windows,evaluate_labels
from ingestion.contract import digest
from observability.coverage import reconcile
from observability.signals import nanos


def load(path):return json.loads(path.read_text())


def lines(path):
    with path.open() as source:return [json.loads(line) for line in source]


def verify_rebuilt_windows(rebuilt,saved,source_closed_ms):
    # Reconciliation stamps the time of its review. A later offline review has
    # a later availability, while the archived delivery/review time must remain
    # unchanged. Rebuild every observation and validate that historical bound.
    if len(rebuilt)!=len(saved):raise ValueError('Independent window roster differs')
    for actual,original in zip(rebuilt,saved):
        if {k:v for k,v in actual.items() if k!='available_ms'}!={k:v for k,v in original.items() if k!='available_ms'}:
            raise ValueError('Independent health observations do not reproduce')
        if type(original['available_ms']) is not int or original['available_ms']<max(source_closed_ms,original['end_ms']):
            raise ValueError('Original review availability precedes its captured source')
    return saved


def verify(directory,training=None):
    directory=Path(directory);receipt=load(directory/'receipt.json');plan=load(directory/'plan.frozen.json')
    if not receipt['passed'] or receipt['restoration_errors']:raise ValueError('Campaign has not passed/restored')
    for name,expected in plan['implementation_sha256'].items():
        if hashlib.sha256((ROOT/name).read_bytes()).hexdigest()!=expected:raise ValueError('Frozen source changed: '+name)
    if plan['horizon_ms']!=30000 or plan['outcome_policy']!='observed-pending-v2':raise ValueError('Scoring protocol changed')
    frozen=nanos(plan['frozen_at'])//1000000;calibration=load(directory/'calibration.frozen.json')
    result={'session_id':receipt['session_id'],'passed':True,'source_revision':plan['source_revision'],
            'plan':plan,'restoration_errors':receipt['restoration_errors'],'runs':{},'artifact_sha256':{}}
    if training is not None:
        from scripts.validate_cct10 import retained_training
        original,retained=retained_training(Path(training),load(ROOT/'configs/reference.local.lock.json')['image'])
        for channel in ('native','independent_reference'):
            for key in ('latency_limits_ms','sample_counts','calibration_sha256'):
                if calibration[channel][key]!=retained[channel][key]:raise ValueError('Healthy calibration input/threshold mismatch')
        result['retained_healthy_training_reconciled']=True
        result['retained_training_run_id']=original['run_id']
        result['retained_training_receipt_sha256']=hashlib.sha256((Path(training)/'receipt.json').read_bytes()).hexdigest()
    for run in plan['runs']:
        folder=directory/'runs'/run;r=load(folder/'receipt.json')
        if not r['passed'] or not r['coverage_review']['verified'] or r['fault']['request_started_ms']<=frozen:
            raise ValueError('Unverified capture or fault preceding plan')
        entries={}
        with gzip.open(folder/'traces.jsonl.gz','rt') as source:
            for line in source:
                row=json.loads(line);entries[row['trace_id']]=row
        pairs=reconcile(entries,lines(folder/'requests.jsonl'),load(folder/'reference-before.json'),
                        load(folder/'reference-after.json'),lines(folder/'reference.jsonl'))
        if digest(pairs)!=digest(lines(folder/'reference-pairs.jsonl')):raise ValueError('Independent request pairing changed')
        pods=lines(folder/'pods.jsonl');a,b=[nanos(t) for t in r['measurement_interval_utc']]
        rebuilt_windows=reference_windows(run,pairs,(a+999999)//1000000,b//1000000,pods)
        source_closed=max((nanos(r['finished_at'])+999999)//1000000,max(p['reference_seen_ms'] for p in pairs))
        windows=verify_rebuilt_windows(rebuilt_windows,load(folder/'reference-service-windows.reviewed.json'),source_closed)
        agreement=evaluate_labels(load(folder/'service-windows.reviewed.json'),windows,run,calibration)
        if agreement!=load(folder/'heldout-label-validation.json'):raise ValueError('Saved health-label matrix differs')
        predictions=lines(folder/'prospective-decisions.jsonl')
        if any(p['emitted_at_ms']<=frozen or p['emitted_at_ms']<p['cutoff_ms'] for p in predictions):
            raise ValueError('Invalid prospective decision timing')
        evaluations=load(folder/'near-limit-evaluations.v2.json')
        verify_evaluations(predictions,windows,calibration['native'],calibration['independent_reference'],evaluations,'productcatalogservice')
        scores=summarize_evaluations(evaluations)
        if scores['partition']!='test':raise ValueError('Reserved packet-loss trial is not held out')
        effect=load(folder/'packet-loss-effect.json')
        if not effect['effect_and_recovery_passed']:raise ValueError('Effect/recovery gate did not pass')
        by_cutoff={p['cutoff_ms']:p for p in predictions};warnings=[]
        for evaluation in evaluations:
            prediction=by_cutoff[evaluation['cutoff_ms']]
            row=next(f for f in evaluation['forecasts'] if f['method']=='near_limit' and f['horizon_ms']==30000)
            for service,lead in row['signed_warning_ms'].items():
                warnings.append({'service':service,'cutoff_ms':prediction['cutoff_ms'],
                    'emitted_at_ms':prediction['emitted_at_ms'],'confirmed_independent_onset_ms':row['onset_ms'][service],
                    'signed_warning_ms':lead,'warning_preceded_fault_request':prediction['emitted_at_ms']<r['fault']['request_started_ms'],
                    'fault_request_minus_emission_ms':r['fault']['request_started_ms']-prediction['emitted_at_ms']})
        requests=lines(folder/'requests.jsonl')
        clock=[(v['completed_epoch']-v['started_epoch'])*1000-v['latency_ms'] for v in requests]
        result['runs'][run]={'scores':scores,'effect':effect,'workload':r['workload_report'],
            'independent_observations_and_labels_rebuilt':True,'original_review_availability_retained_and_bounded':True,
            'execution_source_revision':r['source_revision'],
            'matched_near_limit_warnings':warnings,
            'clock_diagnostic':{'requests':len(clock),'wall_minus_monotonic_max_abs_ms':max(map(abs,clock)),
                                'requests_with_abs_delta_over_2ms':sum(abs(v)>2 for v in clock)},
            'coverage':r['coverage_review'],'independent_server_calls_reconciled':len(pairs),
            'health_label_counts':agreement['counts'],'fault':r['fault']}
        for name in ('receipt.json','prospective-decisions.jsonl','near-limit-evaluations.v2.json',
                'reference-service-windows.reviewed.json','service-windows.reviewed.json',
                'heldout-label-validation.json','packet-loss-effect.json','live-frame-proofs.jsonl'):
            path=folder/name;result['artifact_sha256'][str(path.relative_to(directory))]=hashlib.sha256(path.read_bytes()).hexdigest()
    for name in ('plan.frozen.json','calibration.frozen.json','receipt.json','admission.restored.json','reference-restoration.json'):
        result['artifact_sha256'][name]=hashlib.sha256((directory/name).read_bytes()).hexdigest()
    result['limits']=['Two held-out packet-loss trials on one host; same severity and workload.',
        'Counts are service/cutoff pairs with overlapping horizons, not independent incidents.',
        'Direct-query forecasts are separate from the Kafka/Spark latency experiment.',
        'A successful experimental protocol does not imply useful prediction accuracy.']
    return result


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('campaign',type=Path)
    p.add_argument('output',type=Path,nargs='?');p.add_argument('--training',type=Path);a=p.parse_args()
    result=verify(a.campaign,a.training)
    output=a.output or a.campaign/'independent-verification.json'
    output.write_text(json.dumps(result,indent=2)+'\n')
    print(json.dumps({'passed':result['passed'],'runs':{r:v['scores']['methods'] for r,v in result['runs'].items()}},indent=2))
