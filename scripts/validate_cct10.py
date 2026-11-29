#!/usr/bin/env python3
"""Owner-run healthy calibration and three bounded held-out fault trials.

Run only after the paired tracing benchmark has completed and restored settings.
No empirical completion is asserted until independently reconciled inputs pass.
"""
from collections import defaultdict
import datetime as dt
import gzip
import hashlib
import importlib.util
import inspect
import json
from pathlib import Path
import statistics
import shutil
import subprocess
import sys

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from analytics.heldout_validation import reference_windows,freeze,evaluate_labels
from analytics.evaluate import evaluate,aggregate
from observability.live_windows import LiveWindows
from observability.paired import save,website_ready,quiescent
from observability.reference_control import ReferenceSession
from observability.signals import nanos
from observability.coverage import reconcile
from ingestion.contract import digest
from chaos.scoped_target import ShippingScope


def load(path):return json.loads(Path(path).read_text())


def phase_latency(directory, target_service="productcatalogservice"):
    receipt=load(directory/"receipt.json");fault=receipt["fault"]
    start,end=[nanos(v)/1e9 for v in receipt["measurement_interval_utc"]]
    intervals={"healthy":(start,fault["request_started_ms"]/1000),
               "injection_observed":(fault["injected_observed_ms"]/1000,fault["recovered_observed_ms"]/1000),
               "recovery":(fault["recovered_observed_ms"]/1000,end)}
    values=defaultdict(list)
    for line in gzip.open(directory/"traces.jsonl.gz","rt"):
        trace=json.loads(line)["trace"]
        if not trace:continue
        spans={s["spanID"]:s for s in trace["spans"]}
        for span in spans.values():
            if trace["processes"][span["processID"]]["serviceName"]!=target_service:continue
            tags={t["key"]:t["value"] for t in span.get("tags",[])}
            if tags.get("span.kind")!="server":continue
            refs=[r for r in span.get("references",[]) if r["refType"]=="CHILD_OF"]
            parent=spans.get(refs[0]["spanID"]) if len(refs)==1 else None
            if not parent or not any(t["key"]=="span.kind" and t["value"]=="client" for t in parent.get("tags",[])):continue
            a=parent["startTime"]/1e6;b=(parent["startTime"]+parent["duration"])/1e6
            for phase,(lo,hi) in intervals.items():
                if lo<=a<=b<hi:values[phase].append(parent["duration"]/1000)
    result={k:{"n":len(v),"median_ms":statistics.median(v)} for k,v in values.items() if v}
    if set(result)!={"healthy","injection_observed","recovery"}:raise ValueError("Missing phase latency observations")
    base,during,recovered=(result[k] for k in ("healthy","injection_observed","recovery"))
    result["effect_and_recovery_passed"]=(min(v["n"] for v in (base,during,recovered))>=20 and
        during["median_ms"]>=base["median_ms"]+50 and recovered["median_ms"]<=max(base["median_ms"]*3,base["median_ms"]+10))
    result["scope"]="caller RPC to "+target_service+"; observed phase bounds, boundary-crossing calls excluded"
    save(directory/"phase-latency.json",result)
    return result


def read_windows(directory,run):
    native=load(directory/"service-windows.reviewed.json")
    pairs=[json.loads(s) for s in (directory/"reference-pairs.jsonl").read_text().splitlines()]
    pods=[json.loads(s) for s in (directory/"pods.jsonl").read_text().splitlines()]
    a,b=[nanos(v) for v in load(directory/"receipt.json")["measurement_interval_utc"]]
    independent=reference_windows(run,pairs,(a+999999)//1000000,b//1000000,pods)
    save(directory/"reference-service-windows.reviewed.json",independent)
    return native,independent


def retained_training(source,image):
    """Recheck a healthy archive; never use a failed reserved run for fitting."""
    r=load(source/'receipt.json')
    parent=source.parent.parent
    session=load(parent/'receipt.json')
    if (not r['passed'] or r.get('mode')!='healthy' or r.get('fault') or
        not r.get('coverage_review',{}).get('verified') or session['restoration_errors']):
        raise ValueError('Retained training must be a passed healthy capture with clean restoration')
    if load(parent/'reference-state.json')['image']!=image:
        raise ValueError('Retained training used a different reference image')
    entries={}
    for line in gzip.open(source/'traces.jsonl.gz','rt'):
        row=json.loads(line);entries[row['trace_id']]=row
    requests=[json.loads(s) for s in (source/'requests.jsonl').read_text().splitlines()]
    ledger=[json.loads(s) for s in (source/'reference.jsonl').read_text().splitlines()]
    pairs=reconcile(entries,requests,load(source/'reference-before.json'),load(source/'reference-after.json'),ledger)
    saved=[json.loads(s) for s in (source/'reference-pairs.jsonl').read_text().splitlines()]
    if digest(pairs)!=digest(saved):raise ValueError('Retained healthy independent reconciliation changed')
    return r,load(parent/'calibration.frozen.json')


def parse_args(argv=None):
    import argparse
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--session-id",required=True)
    p.add_argument("--after-pair",type=Path,required=True)
    p.add_argument("--campaign",default="20261127")
    p.add_argument("--reuse-healthy",type=Path,help="Reconcile an existing passed healthy run; retain thresholds unchanged and reserve fresh fault IDs")
    p.add_argument("--near-limit", action="store_true",
                   help="Reserve a fresh campaign for the 30-second near-limit comparison")
    p.add_argument("--test-only", action="store_true",
                   help="Reserve fresh test IDs only; use a separately completed validation run without reclassifying it")
    p.add_argument("--prior-validation", type=Path,
                   help="Passed validation run from an earlier restored attempt, retained as validation in the new split")
    p.add_argument("--test-count", type=int, choices=(1,2), default=2,
                   help="Number of fresh test IDs in a test-only retry (default: 2)")
    p.add_argument("--test-target", choices=("productcatalogservice","shippingservice"), default="productcatalogservice")
    p.add_argument("--workers", type=int, choices=(12,24,32), default=24,
                   help="Bounded generator capacity; arrivals, resource limits and abort gates stay unchanged")
    a=p.parse_args(argv)
    if a.test_only and (not a.near_limit or not a.reuse_healthy or not a.prior_validation):
        raise ValueError("Test-only retry requires --near-limit, --reuse-healthy and --prior-validation")
    if a.prior_validation and not a.test_only:
        raise ValueError("--prior-validation requires --test-only")
    if not a.test_only and a.test_count != 2:
        raise ValueError("--test-count=1 requires --test-only")
    return a


def capture_options(reference,observer,mode,target_service,workers):
    return dict(profile="balanced",mode=mode,reference=reference,observer=observer,
                target_service=target_service,workers=workers)


def main():
    a=parse_args()
    a.after_pair=a.after_pair.resolve()
    paired=load(a.after_pair/"receipt.json")
    if not paired["passed"] or paired["restoration_errors"]:raise ValueError("Paired measurement has not passed/restored")
    if not a.session_id.startswith("cct-validation-"):raise ValueError("Use a unique validation session ID")
    directory=ROOT/"outputs/validation"/a.session_id;directory.mkdir(parents=True,exist_ok=False)
    plan={"train":[f"cct-probe-cct10-train-{a.campaign}-01"],
          "validation":[f"cct-probe-cct10-validation-{a.campaign}-01"],
          "test":[f"cct-probe-cct10-test-{a.campaign}-01",f"cct-probe-cct10-test-{a.campaign}-02"]}
    prior=None
    if a.test_only:
        plan['test']=plan['test'][:a.test_count]
        a.prior_validation=a.prior_validation.resolve()
        prior=load(a.prior_validation/'receipt.json')
        prior_campaign=load(a.prior_validation.parent.parent/'receipt.json')
        prior_plan=load(a.prior_validation.parent.parent/'near-limit-plan.json')
        prior_frozen=load(a.prior_validation.parent.parent/'calibration.frozen.json')
        if (prior['run_id']!=a.prior_validation.name or prior['mode']!='fault' or not prior['passed'] or
                not prior.get('coverage_review',{}).get('verified') or
                not load(a.prior_validation/'phase-latency.json')['effect_and_recovery_passed'] or
                prior_campaign['restoration_errors'] or prior_plan['method']!='near_limit' or
                prior['run_id'] not in prior_plan['split']['validation'] or
                not (a.prior_validation/'near-limit-evaluations.v2.json').exists()):
            raise ValueError('Prior validation must have passed capture, coverage, effect and restoration')
        plan['validation']=[prior['run_id']]
    lock=load(ROOT/"configs/reference.local.lock.json")
    retained=None
    if a.reuse_healthy:
        a.reuse_healthy=a.reuse_healthy.resolve()
        retained=retained_training(a.reuse_healthy,lock['image'])
        plan['train']=[retained[0]['run_id']]
    if prior:
        for channel in ('native','independent_reference'):
            if any(prior_frozen[channel][key]!=retained[1][channel][key] for key in
                   ('latency_limits_ms','sample_counts','calibration_sha256')):
                raise ValueError('Prior validation used different healthy training observations or thresholds')
        for name in ('analytics/forecast.py','analytics/health.py','analytics/evaluate.py'):
            if hashlib.sha256((ROOT/name).read_bytes()).hexdigest()!=prior_plan['implementation_sha256'][name]:
                raise ValueError('Prior validation used a different forecast or scoring implementation')
    fault_targets={run:(a.test_target if run==plan['test'][-1] else 'productcatalogservice')
                   for run in plan['validation']+plan['test']}
    if a.near_limit:
        previous = load(ROOT/"docs/evidence/CCT-10-validation-20261128.json")["runs"]
        if set(plan["test"] + plan["validation"]) & previous.keys():
            raise ValueError("Reserve new validation and test IDs for the near-limit comparison")
        sources = ("analytics/forecast.py", "analytics/health.py", "analytics/evaluate.py",
                   "observability/live_windows.py", "scripts/validate_cct10.py",
                   "observability/reference_control.py", "observability/coverage.py",
                   "scripts/cct10_pilot.py", "workload/balanced_capture.py")
        save(directory/"near-limit-plan.json", {
            "frozen_utc": dt.datetime.now(dt.timezone.utc).isoformat(), "split": plan,
            "method": "near_limit", "score_threshold": 0.8, "horizon_ms": 30000,
            "outcome_policy": "observed-pending-v2", "comparators": "all five existing methods",
            "fault_targets":fault_targets,"max_workers":a.workers,
            "test_only_retry": a.test_only,
            "prior_validation_source": str(a.prior_validation.relative_to(ROOT)) if prior else None,
            "prior_validation_evaluations_sha256": hashlib.sha256((a.prior_validation/'near-limit-evaluations.v2.json').read_bytes()).hexdigest() if prior else None,
            "implementation_sha256": {f: hashlib.sha256((ROOT/f).read_bytes()).hexdigest() for f in sources},
        })
    save(directory/"split.json",plan)
    receipt={"passed":False,"actor":"owner-assisted validation","paired_evidence":str(a.after_pair.relative_to(ROOT)),
             "test_only_retry":a.test_only,
             "split":plan,"runs":{},"restoration_errors":[],"teammate_signoff_recorded":False,"fault_targets":fault_targets}
    expected_original=load(a.reuse_healthy.parent.parent/'reference-state.json')['original_deployments'] if retained else None
    reference=ReferenceSession(directory,a.session_id,lock["image"],expected_original)
    if prior:
        receipt['prior_validation_source']=str(a.prior_validation.relative_to(ROOT))
    spec=importlib.util.spec_from_file_location("cct_capture",ROOT/"scripts/cct10_pilot.py")
    capture=importlib.util.module_from_spec(spec);spec.loader.exec_module(capture)
    # Fail before any cluster mutation if independently merged runner APIs differ.
    inspect.signature(capture.run_protocol).bind('cct-probe-preflight',directory/'preflight',
        **capture_options(reference,None,'fault',a.test_target,a.workers))
    scope=ShippingScope(directory,plan["test"][-1]) if a.test_target=="shippingservice" else None
    try:
        if scope:scope.install()
        reference.install();reference.connect();website_ready()
        def collect(run,mode,calibration=None):
            out=directory/"runs"/run
            observer=LiveWindows(calibration, near_limit=a.near_limit)
            result=capture.run_protocol(run,out,**capture_options(reference,observer,mode,
                fault_targets.get(run,"productcatalogservice"),a.workers))
            receipt["runs"][run]={"passed":result["passed"],"coverage_review":result.get("coverage_review"),"error":result.get("error")}
            save(directory/"progress.json",receipt)
            if not result["passed"] or not result.get("coverage_review",{}).get("verified"):
                raise ValueError("Capture or independent coverage failed: "+run+"; see its retained receipt")
            if observer.errors:raise ValueError("Prospective observer error: "+str(observer.errors))
            return out,result,observer
        train=plan["train"][0]
        if retained:
            out=directory/'runs'/train;shutil.copytree(a.reuse_healthy,out)
            result=retained[0]
            receipt['reused_healthy_source']=str(a.reuse_healthy.relative_to(ROOT))
            receipt['runs'][train]={'passed':True,'coverage_review':result['coverage_review'],'retained_training':True}
            live=load(out/'live-observation-summary.json')
            if live['verified_frames']<3:raise ValueError('Retained training has too few timely live frames')
        else:out,result,observer=collect(train,"healthy")
        if retained:
            native=load(out/'service-windows.reviewed.json')
            independent=load(out/'reference-service-windows.reviewed.json')
        else:native,independent=read_windows(out,train)
        bounds={train:[nanos(v)//1000000 for v in result["measurement_interval_utc"]]}
        save(directory/"healthy-intervals.json",bounds)
        frozen=freeze(native,independent,plan,bounds)
        if retained:
            for channel in ('native','independent_reference'):
                for key in ('latency_limits_ms','sample_counts','calibration_sha256'):
                    if frozen[channel][key]!=retained[1][channel][key]:
                        raise ValueError('Retry changed healthy threshold values or training observations')
            frozen['retry_scope']='unchanged healthy thresholds and observations; fresh reserved run IDs with archived training provenance'
        save(directory/"calibration.frozen.json",frozen)
        if not retained and len(observer.frames)<3:raise ValueError("Healthy live coverage produced fewer than three timely verified frames")
        print("Training-only thresholds frozen for all ten services in both channels",flush=True)
        for run in ([] if a.test_only else plan["validation"])+plan["test"]:
            out,result,observer=collect(run,"fault",frozen["native"])
            native,independent=read_windows(out,run)
            comparison=evaluate_labels(native,independent,run,frozen)
            save(out/"heldout-label-validation.json",comparison)
            evaluations=[evaluate(p,independent,frozen["native"],"independent Envoy upstream-completion ledger and HCM counters",
                                  fault_targets[run],frozen["independent_reference"]) for p in observer.predictions]
            save(out/"prospective-evaluations.json",evaluations)
            if not evaluations:raise ValueError("No timely prospective decisions were recorded for "+run)
            save(out/"prospective-summary.json",aggregate(evaluations))
            if a.near_limit:
                comparison = [evaluate(prediction, independent, frozen["native"],
                              "independent Envoy upstream-completion ledger and HCM counters",
                              fault_targets[run], frozen["independent_reference"], True)
                              for prediction in observer.predictions]
                save(out/"near-limit-evaluations.v2.json", comparison)
                save(out/"near-limit-summary.v2.json", [row for row in aggregate(comparison)
                                                       if row["horizon_ms"] == 30000])
            latency=phase_latency(out,fault_targets[run])
            receipt["runs"][run]["effect_and_recovery_passed"]=latency["effect_and_recovery_passed"]
            if not latency["effect_and_recovery_passed"]:raise ValueError("Fault effect/recovery latency did not pass its declared gate")
        receipt["passed"]=True
    except BaseException as e:
        receipt["error"]=str(e);print("Validation stopped: "+str(e),flush=True)
    finally:
        receipt["restoration_errors"]=(scope.restore() if scope else [])+reference.restore()
        try:website_ready();quiescent();receipt["frontend_recovered"]=True
        except Exception as e:receipt["restoration_errors"].append(str(e))
        receipt["passed"] &= not receipt["restoration_errors"]
        receipt["finished_at"]=dt.datetime.now(dt.timezone.utc).isoformat()
        save(directory/"receipt.json",receipt)
        print(json.dumps({"passed":receipt["passed"],"error":receipt.get("error"),"restoration_errors":receipt["restoration_errors"],"evidence":str(directory)}),flush=True)
    return 0 if receipt["passed"] else 1


if __name__=="__main__":sys.exit(main())
