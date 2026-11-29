#!/usr/bin/env python3
"""Select timing settings using declared historical validation runs only."""
import argparse
import copy
import hashlib
import json
from pathlib import Path
from statistics import median
import sys

ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT))
from analytics.health import latest
from analytics.timing import specification,add_forecasts,health_binding
from analytics.timing_evaluate import evaluate_timed
from ingestion.contract import digest


def load(path):return json.loads(path.read_text())


def read_development(folder):
    r=load(folder/'receipt.json');parent=load(folder.parent.parent/'receipt.json')
    cal=load(folder.parent.parent/'calibration.frozen.json')
    run=r['run_id']
    if (not r['passed'] or not r.get('coverage_review',{}).get('verified') or parent['restoration_errors']
        or run not in cal['native']['split']['validation']):
        raise ValueError('Use a passed/restored original validation run; held-out tests are not selection data')
    frames=[json.loads(s) for s in (folder/'live-frame-proofs.jsonl').read_text().splitlines()]
    windows=[row for frame in frames for row in frame['window_rows']]
    predictions=[json.loads(s) for s in (folder/'prospective-decisions.jsonl').read_text().splitlines()]
    for p in predictions:
        rows=latest(windows,p['cutoff_ms'])
        if digest(sorted(rows,key=lambda r:(r['service'],r['end_ms'])))!=p['feature_sha256']:
            raise ValueError('Historical timely input fingerprint does not reproduce')
    return {'run_id':run,'calibration':cal,'windows':windows,'predictions':predictions,
        'outcomes':load(folder/'reference-service-windows.reviewed.json'),
        'input_sha256':{n:hashlib.sha256((folder/n).read_bytes()).hexdigest() for n in (
            'receipt.json','live-frame-proofs.jsonl','prospective-decisions.jsonl','reference-service-windows.reviewed.json')}}


def assess(data,model):
    counts={'tp':0,'fp':0,'fn':0,'scorable':0,'eligible':0};residuals=[];timing_errors=[]
    for base in data['predictions']:
        p=add_forecasts(base,data['windows'],data['calibration']['native'],model,(30000,))
        p['forecasts']=[f for f in p['forecasts'] if f['method']=='trend_eta']
        e=evaluate_timed(p,data['outcomes'],data['calibration']['native'],
            'independent archived Envoy service windows; development replay only',
            outcome_calibration=data['calibration']['independent_reference'],allow_observed_pending=True)
        row=e['forecasts'][0]
        for key in ('tp','fp','fn'):counts[key]+=row[key]
        counts['scorable']+=row['scorable_count'];counts['eligible']+=row['eligible_count']
        estimates=p['forecasts'][0]['estimated_time_to_impact_ms']
        for service,at in row['onset_ms'].items():
            if service in estimates:
                delta=at-p['cutoff_ms']-estimates[service]
                residuals.append(delta);timing_errors.append(abs(delta))
    tp,fp,fn=(counts[k] for k in ('tp','fp','fn'));denom=2*tp+fp+fn
    return dict(counts,micro_f1=2*tp/denom if denom else None,
        conditional_timing_mae_ms=sum(timing_errors)/len(timing_errors) if timing_errors else None,
        timing_pairs=len(timing_errors),timing_residual_median_ms=median(residuals) if residuals else None)


def select(training,validation):
    ids=[d['run_id'] for d in training+validation]
    if len(ids)!=len(set(ids)) or not training or not validation:raise ValueError('Declare disjoint whole development runs')
    binding=health_binding(training[0]['calibration']['native'])
    if any(health_binding(d['calibration']['native'])!=binding for d in training+validation):
        raise ValueError('Development health training observations or thresholds differ')
    candidates=[]
    for history in (2,3,4):
        for ratio in (.4,.6,.8):
            model=specification(training[0]['calibration']['native'],history,ratio)
            original=[assess(d,model) for d in training]
            corrections=[r['timing_residual_median_ms'] for r in original if r['timing_pairs']]
            width=training[0]['calibration']['native']['width_ms']
            model['eta_offset_ms']=round(max(-width,min(width,median(corrections)))) if corrections else 0
            train=[assess(d,model) for d in training];valid=[assess(d,model) for d in validation]
            mean_f1=sum(r['micro_f1'] or 0 for r in valid)/len(valid)
            candidates.append({'settings':model,'training_by_run':dict(zip([d['run_id'] for d in training],train)),
                'validation_by_run':dict(zip([d['run_id'] for d in validation],valid)),
                'validation_run_mean_micro_f1':mean_f1,'validation_false_positives':sum(r['fp'] for r in valid),
                'training_timing_matches':sum(r['timing_pairs'] for r in original)})
    chosen=min(candidates,key=lambda r:(-r['validation_run_mean_micro_f1'],r['validation_false_positives'],
        -r['settings']['history_windows'],-r['settings']['min_ratio']))
    model=copy.deepcopy(chosen['settings'])
    model.update(development_training_runs=[d['run_id'] for d in training],
        development_validation_runs=[d['run_id'] for d in validation],
        training_timing_matches=chosen['training_timing_matches'],
        offset_empirically_calibrated=chosen['training_timing_matches']>0,
        selection_rule='Maximize equal-run validation micro F1, then fewer false positives; prefer more history/higher ratio on ties.',
        source_sha256={n:hashlib.sha256((ROOT/n).read_bytes()).hexdigest() for n in (
            'analytics/timing.py','analytics/timing_evaluate.py','scripts/select_timing_model.py')})
    return model,{'candidates':candidates,'selected':chosen,
        'inputs':{d['run_id']:d['input_sha256'] for d in training+validation},
        'scope':'Development replay on original validation runs. No held-out test score or historical warning claim.'}


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--train',type=Path,action='append',required=True)
    p.add_argument('--validation',type=Path,action='append',required=True);p.add_argument('--output',type=Path,required=True)
    a=p.parse_args();a.output.mkdir(parents=True,exist_ok=False)
    model,receipt=select([read_development(d) for d in a.train],[read_development(d) for d in a.validation])
    for name,value in [('timing-model.frozen.json',model),('selection.json',receipt)]:
        (a.output/name).write_text(json.dumps(value,indent=2)+'\n')
    print(json.dumps({'output':str(a.output),'selected':receipt['selected']},indent=2))
