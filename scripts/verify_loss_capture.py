#!/usr/bin/env python3
"""Reconcile a restored packet-loss campaign and rebuild all six evaluations."""
import gzip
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


def verify(directory):
    directory=Path(directory);receipt=load(directory/'receipt.json');plan=load(directory/'plan.frozen.json')
    if not receipt['passed'] or receipt['restoration_errors']:raise ValueError('Campaign has not passed/restored')
    for name,expected in plan['implementation_sha256'].items():
        if hashlib.sha256((ROOT/name).read_bytes()).hexdigest()!=expected:raise ValueError('Frozen source changed: '+name)
    if plan['horizon_ms']!=30000 or plan['outcome_policy']!='observed-pending-v2':raise ValueError('Scoring protocol changed')
    frozen=nanos(plan['frozen_at'])//1000000;calibration=load(directory/'calibration.frozen.json')
    result={'session_id':receipt['session_id'],'passed':True,'source_revision':plan['source_revision'],
            'plan':plan,'restoration_errors':receipt['restoration_errors'],'runs':{},'artifact_sha256':{}}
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
        windows=reference_windows(run,pairs,(a+999999)//1000000,b//1000000,pods)
        if windows!=load(folder/'reference-service-windows.reviewed.json'):raise ValueError('Independent health inputs do not reproduce')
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
        result['runs'][run]={'scores':scores,'effect':effect,'workload':r['workload_report'],
            'coverage':r['coverage_review'],'independent_server_calls_reconciled':len(pairs),
            'health_label_counts':agreement['counts'],'fault':r['fault']}
        for name in ('receipt.json','prospective-decisions.jsonl','near-limit-evaluations.v2.json',
                'reference-service-windows.reviewed.json','heldout-label-validation.json','packet-loss-effect.json'):
            path=folder/name;result['artifact_sha256'][str(path.relative_to(directory))]=hashlib.sha256(path.read_bytes()).hexdigest()
    for name in ('plan.frozen.json','calibration.frozen.json','receipt.json','admission.restored.json','reference-restoration.json'):
        result['artifact_sha256'][name]=hashlib.sha256((directory/name).read_bytes()).hexdigest()
    result['limits']=['Two held-out packet-loss trials on one host; same severity and workload.',
        'Counts are service/cutoff pairs with overlapping horizons, not independent incidents.',
        'Direct-query forecasts are separate from the Kafka/Spark latency experiment.',
        'A successful experimental protocol does not imply useful prediction accuracy.']
    return result


if __name__=='__main__':
    result=verify(Path(sys.argv[1]))
    output=Path(sys.argv[2]) if len(sys.argv)>2 else Path(sys.argv[1])/'independent-verification.json'
    output.write_text(json.dumps(result,indent=2)+'\n')
    print(json.dumps({'passed':result['passed'],'runs':{r:v['scores']['methods'] for r,v in result['runs'].items()}},indent=2))
