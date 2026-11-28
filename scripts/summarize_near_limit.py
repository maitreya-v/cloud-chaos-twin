#!/usr/bin/env python3
"""Summarize a frozen fresh comparison without pooling validation/test runs."""
import argparse
from collections import defaultdict
import hashlib
import json
from pathlib import Path
import sys

ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT))
from observability.signals import nanos


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('campaign',type=Path);p.add_argument('--public-evidence',type=Path)
    a=p.parse_args();folder=a.campaign;receipt=json.loads((folder/'receipt.json').read_text());plan=json.loads((folder/'near-limit-plan.json').read_text())
    result={'campaign':folder.name,'passed':receipt['passed'],'restoration_errors':receipt['restoration_errors'],
        'plan':plan,'runs':{},'personal_joint_signoff_recorded':False,
        'limits':['One validation run and two held-out tests on one host; targets differ across tests.',
                  'Overlapping decision horizons are correlated; counts are service/cutoff observations, not independent incidents.',
                  'Healthy calibration was reused unchanged; the original November 28 trials are development data for this candidate.',
                  'Direct trace-query predictions do not establish warning through the Kafka/Spark path.']}
    if (folder/'reporting-plan.json').exists():result['reporting_plan']=json.loads((folder/'reporting-plan.json').read_text())
    frozen_ms=nanos(plan['frozen_utc'].replace('+00:00','Z'))//1000000
    for name,expected in plan['implementation_sha256'].items():
        if hashlib.sha256((ROOT/name).read_bytes()).hexdigest()!=expected:
            raise ValueError('Frozen implementation differs at review: '+name)
    result['frozen_implementation_matches']=True
    for run in plan['split']['validation']+plan['split']['test']:
        d=folder/'runs'/run;r=json.loads((d/'receipt.json').read_text())
        if r.get('fault_target','productcatalogservice')!=plan['fault_targets'][run]:raise ValueError('Recorded and reserved targets differ')
        if frozen_ms>=r['fault']['request_started_ms']:raise ValueError('Rule plan followed a reserved fault')
        scores=json.loads((d/'near-limit-evaluations.v2.json').read_text())
        metrics=defaultdict(lambda:{'tp':0,'fp':0,'fn':0,'empty_empty_cutoffs':0,'scorable_service_cutoffs':0,
            'eligible_service_cutoffs':0,'censored_service_cutoffs':0,'positive_warning_count':0,'late_warning_count':0,
            'control_cutoffs':0,'control_false_positive_service_cutoffs':0})
        cutoff_emissions={x['cutoff_ms']:x['emitted_at_ms'] for x in (json.loads(s) for s in (d/'prospective-decisions.jsonl').read_text().splitlines())}
        end=nanos(r['measurement_interval_utc'][1])//1000000
        for e in scores:
            rows=[x for x in e['forecasts'] if x['horizon_ms']==30000]
            if len(rows)!=6:raise ValueError('Expected the fixed candidate and all five baselines')
            reference=rows[0]
            for f in rows:
                for key in ('scorable_count','actual_new','censored'):
                    if f[key]!=reference[key]:raise ValueError('Methods were scored on different eligible outcomes')
                v=metrics[f['method']]
                for key in ('tp','fp','fn','positive_warning_count','late_warning_count'):v[key]+=f[key]
                v['empty_empty_cutoffs']+=f['empty_empty'];v['scorable_service_cutoffs']+=f['scorable_count']
                v['eligible_service_cutoffs']+=f['eligible_count'];v['censored_service_cutoffs']+=len(f['censored'])
                control=(e['cutoff_ms']+30000<=r['fault']['request_started_ms'] or
                    r['fault']['recovered_observed_ms']+30000<=e['cutoff_ms'] and e['cutoff_ms']+30000<=end)
                if control:v['control_cutoffs']+=1;v['control_false_positive_service_cutoffs']+=f['fp']
        for v in metrics.values():
            tp,fp,fn=(v[k] for k in ('tp','fp','fn'));v['micro_f1']=2*tp/(2*tp+fp+fn) if 2*tp+fp+fn else None
            v['precision']=tp/(tp+fp) if tp+fp else None;v['recall']=tp/(tp+fn) if tp+fn else None
            v['scorable_coverage']=v['scorable_service_cutoffs']/v['eligible_service_cutoffs'] if v['eligible_service_cutoffs'] else None
        result['runs'][run]={'partition':'validation' if run in plan['split']['validation'] else 'test',
            'target':plan['fault_targets'][run],'passed':r['passed'],'coverage':r['coverage_review'],
            'workload':r['workload_report'],'effect_and_recovery':json.loads((d/'phase-latency.json').read_text()),
            'method_metrics_30s':dict(metrics),'prospective_decisions':len(scores),
            'decision_emissions_after_plan':all(t>=frozen_ms for t in cutoff_emissions.values()),
            'health_label_agreement':{k:v for k,v in json.loads((d/'heldout-label-validation.json').read_text()).items() if k!='timeline'}}
    for name in ('fault-scope.restored','final-shared-health','reuse-context'):
        path=folder/(name+'.json')
        if path.exists():result[name]=json.loads(path.read_text())
    result['artifact_hashes']={str(p.relative_to(folder)):hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(folder.rglob('*')) if p.is_file() and p.name!='near-limit-report.json'}
    (folder/'near-limit-report.json').write_text(json.dumps(result,indent=2)+'\n')
    if a.public_evidence:a.public_evidence.write_text(json.dumps(result,indent=2)+'\n')
    print(json.dumps({'passed':result['passed'],'runs':len(result['runs']),
        'candidate_by_run':{run:r['method_metrics_30s']['near_limit'] for run,r in result['runs'].items()}}))


if __name__=='__main__':main()
