#!/usr/bin/env python3
"""Two predeclared held-out packet-loss trials with coverage and restoration."""
import argparse
import copy
from collections import defaultdict
import gzip
import hashlib
import json
import re
from pathlib import Path
import statistics
import subprocess
import sys

ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT))
from scripts import cct10_pilot as pilot
from scripts.validate_cct10 import read_windows,retained_training
from observability.paired import get,kube,website_ready,quiescent
from observability.reference_control import ReferenceSession
from observability.live_windows import LiveWindows
from observability.signals import nanos
from analytics.evaluate import evaluate,aggregate
from analytics.heldout_validation import evaluate_labels,freeze
from chaos.loss_scope import LossScope,POLICY


def load(path):return json.loads(Path(path).read_text())


def phase_effect(directory):
    r=load(directory/'receipt.json');fault=r['fault']
    start,end=[nanos(v)/1e9 for v in r['measurement_interval_utc']]
    intervals={'healthy':(start,fault['request_started_ms']/1000),
        'loss_active':(fault['injected_observed_ms']/1000,fault['recovered_observed_ms']/1000),
        'recovery':(fault['recovered_observed_ms']/1000,end)}
    values=defaultdict(list)
    for line in gzip.open(directory/'traces.jsonl.gz','rt'):
        trace=json.loads(line)['trace']
        if not trace:continue
        spans={s['spanID']:s for s in trace['spans']}
        for span in spans.values():
            if trace['processes'][span['processID']]['serviceName']!='productcatalogservice':continue
            if not any(t['key']=='span.kind' and t['value']=='server' for t in span.get('tags',[])):continue
            refs=[x for x in span.get('references',[]) if x['refType']=='CHILD_OF']
            parent=spans.get(refs[0]['spanID']) if len(refs)==1 else None
            if not parent or not any(t['key']=='span.kind' and t['value']=='client' for t in parent.get('tags',[])):continue
            lo=parent['startTime']/1e6;hi=(parent['startTime']+parent['duration'])/1e6
            for phase,(a,b) in intervals.items():
                if a<=lo<=hi<b:values[phase].append(parent['duration']/1000)
    from processing.live import percentile
    result={k:{'n':len(v),'median_ms':statistics.median(v),'p95_ms':percentile(v,.95)} for k,v in values.items() if v}
    if set(result)!=set(intervals):raise ValueError('A measured packet-loss phase is missing')
    a,b,c=(result[k] for k in intervals)
    result['effect_and_recovery_passed']=(min(x['n'] for x in (a,b,c))>=20 and
        b['p95_ms']>=max(2*a['p95_ms'],a['p95_ms']+50) and c['p95_ms']<=max(3*a['p95_ms'],a['p95_ms']+10))
    result['scope']='Caller RPCs wholly within observed phase bounds; fixed p95 effect/recovery gate, not the delay median gate.'
    pilot.save(directory/'packet-loss-effect.json',result);return result


def admission_checks(run):
    good=pilot.fault_manifest(run,mechanism='loss')
    checks=[('fixed owner loss',good,True)]
    for name,path,value in [('greater loss',('loss','loss'),'11'),('longer duration',('duration',),'31s'),
            ('other target',('selector','labelSelectors','app'),'shippingservice'),('all pods',('mode',),'all'),
            ('incoming fault',('direction',),'from'),('remote cluster',('remoteCluster',),'other')]:
        bad=copy.deepcopy(good);node=bad['spec']
        for part in path[:-1]:node=node[part]
        node[path[-1]]=value;checks.append((name,bad,False))
    result=[]
    for label,obj,expected in checks:
        try:kube(['create','--dry-run=server','-f','-'],obj);allowed=True
        except RuntimeError as error:
            if POLICY not in str(error) or 'denied' not in str(error).lower():raise
            allowed=False
        result.append({'case':label,'expected_admitted':expected,'admitted':allowed})
        if allowed!=expected:raise ValueError('Unexpected packet-loss admission: '+label)
    return result


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--session-id',required=True)
    p.add_argument('--training',type=Path,required=True);p.add_argument('--campaign',default='20261129');a=p.parse_args()
    if not a.session_id.startswith('cct-loss-'):raise ValueError('Use a unique cct-loss-* session')
    if not re.fullmatch(r'[a-z0-9]{8,14}',a.campaign):raise ValueError('Use a unique short campaign identifier')
    directory=ROOT/'outputs/packet-loss'/a.session_id;directory.mkdir(parents=True,exist_ok=False)
    lock=load(ROOT/'configs/reference.local.lock.json')
    _,retained=retained_training(a.training.resolve(),lock['image'])
    runs=[f'cct-probe-loss-{a.campaign}-{i:02d}' for i in (1,2)]
    split=copy.deepcopy(retained['native']['split']);split['test']=runs
    calibration=freeze(load(a.training/'service-windows.reviewed.json'),
        load(a.training/'reference-service-windows.reviewed.json'),split,retained['native']['healthy_intervals'])
    for channel in ('native','independent_reference'):
        for key in ('latency_limits_ms','sample_counts','calibration_sha256'):
            if calibration[channel][key]!=retained[channel][key]:raise ValueError('Retained healthy thresholds or inputs changed')
    source=subprocess.check_output(['git','rev-parse','HEAD'],text=True,cwd=ROOT).strip()
    plan={'frozen_at':pilot.utc(),'source_revision':source,'runs':runs,'partitions':{r:'held-out-test' for r in runs},
        'training_source':str(a.training),'mechanism':'outgoing packet loss','target':'productcatalogservice',
        'loss_percent':10,'duration_seconds':30,'workers':32,'horizon_ms':30000,'outcome_policy':'observed-pending-v2',
        'candidate':'unchanged near_limit threshold 0.8; all five baselines unchanged','split':split,
        'effect_gate':'n>=20 per phase; active caller p95 >= max(2*healthy p95, healthy p95+50ms); recovered p95 <= max(3*healthy p95, healthy p95+10ms)',
        'acceptance':'full independent request reconciliation; fault injected and recovered; no shopping errors; exact cluster restoration',
        'implementation_sha256':{f:hashlib.sha256((ROOT/f).read_bytes()).hexdigest() for f in (
            'scripts/packet_loss_trial.py','chaos/loss_scope.py','scripts/cct10_pilot.py','analytics/forecast.py',
            'analytics/evaluate.py','analytics/health.py','observability/live_windows.py','workload/balanced_capture.py')}}
    pilot.save(directory/'plan.frozen.json',plan);pilot.save(directory/'calibration.frozen.json',calibration)
    original=load(a.training.resolve().parent.parent/'reference-state.json')['original_deployments']
    reference=ReferenceSession(directory,a.session_id,lock['image'],original)
    scope=LossScope(directory);scope.runs=runs
    receipt={'session_id':a.session_id,'passed':False,'runs':{},'restoration_errors':[],'plan_sha256':hashlib.sha256((directory/'plan.frozen.json').read_bytes()).hexdigest()}
    try:
        scope.install(runs[0]);receipt['admission_checks']=admission_checks(runs[0])
        reference.install();reference.connect();website_ready()
        for run in runs:
            out=directory/'runs'/run;observer=LiveWindows(calibration['native'],near_limit=True)
            result=pilot.run_protocol(run,out,profile='balanced',mode='fault',reference=reference,observer=observer,
                                      target_service='productcatalogservice',workers=32,mechanism='loss')
            receipt['runs'][run]={'capture_passed':result['passed'],'coverage':result.get('coverage_review'),
                'capture_error':result.get('error'),'cleanup_errors':result['cleanup_errors']}
            pilot.save(directory/'progress.json',receipt)
            if not result['passed'] or not result.get('coverage_review',{}).get('verified'):
                raise ValueError('Packet-loss capture/independent coverage failed; preserve the negative attempt')
            native,independent=read_windows(out,run)
            pilot.save(out/'heldout-label-validation.json',evaluate_labels(native,independent,run,calibration))
            evaluations=[evaluate(prediction,independent,calibration['native'],
                'independent Envoy ledger and HCM counters','productcatalogservice',calibration['independent_reference'],True)
                for prediction in observer.predictions]
            if not evaluations:raise ValueError('No timely prospective observations; forecast assessment is incomplete')
            pilot.save(out/'near-limit-evaluations.v2.json',evaluations)
            summary=[v for v in aggregate(evaluations) if v['horizon_ms']==30000]
            pilot.save(out/'near-limit-summary.v2.json',summary)
            effect=phase_effect(out)
            receipt['runs'][run].update(effect=effect,forecasts_30s=summary,prospective_decisions=len(evaluations))
            if not effect['effect_and_recovery_passed']:raise ValueError('Predeclared packet-loss effect/recovery gate failed')
        receipt['passed']=True
    except BaseException as error:
        receipt['error']=str(error);print('Packet-loss test stopped: '+str(error),flush=True)
    finally:
        receipt['restoration_errors']=scope.restore()+reference.restore()
        try:website_ready();quiescent();receipt['frontend_recovered']=True
        except Exception as error:receipt['restoration_errors'].append(str(error))
        receipt['passed']=bool(receipt['passed'] and not receipt['restoration_errors'])
        receipt['finished_at']=pilot.utc();pilot.save(directory/'receipt.json',receipt)
        print(json.dumps({'passed':receipt['passed'],'error':receipt.get('error'),'restoration_errors':receipt['restoration_errors']}),flush=True)
    return 0 if receipt['passed'] else 1


if __name__=='__main__':sys.exit(main())
