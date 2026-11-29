"""Audit published campaign counts and replay both outcome policies on the synthetic control."""
import argparse
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from analytics.demo import BASE, SERVICES, fixture
from analytics.evaluate import evaluate
from analytics.forecast import predict
from analytics.health import fit
from analytics.io import read_json, write_json

SHARED_RUN = "cct-probe-cct10-test-20261128j-01"
LABEL_RUN = "cct-probe-cct10-test-20261128c-02"
METHODS = {"near_limit", "no_additional", "reverse_one_hop", "reverse_reachable",
           "distance_weighted", "temporal_risk"}


def reduce_counts(metrics):
    if set(metrics) != METHODS:
        raise ValueError("Expected all six methods")
    rows = {}
    for method, values in metrics.items():
        tp, fp, fn = [values[k] for k in ("tp", "fp", "fn")]
        denom = 2*tp + fp + fn
        micro = 2*tp/denom if denom else None
        if "micro_f1" in values and micro != values["micro_f1"]:
            raise ValueError("Count-derived and reported micro F1 differ for " + method)
        rows[method] = {"tp": tp, "fp": fp, "fn": fn, "micro_f1": micro,
                        "reported_mean_cutoff_f1": values.get("f1_run_mean"),
                        "signed_warning_ms": [] if tp == 0 else values.get("signed_warning_ms"),
                        "median_signed_warning_ms": values.get("median_signed_warning_ms")}
    return rows


def measured_results(shared, other):
    j = shared["valid_test"]
    if (j["run_id"] != SHARED_RUN or not j["passed"] or not j["effect_and_recovery_passed"]
            or shared["passed"] or shared["restoration_errors"]):
        raise ValueError("Unexpected status for the valid run or its partial campaign")
    rows = reduce_counts(j["near_limit_30s"])
    for method, entry in rows.items():
        entry["mean_cutoff_coverage"] = j["near_limit_30s"][method]["coverage_run_mean"]
    results = {SHARED_RUN: {"partition":"test", "decisions":j["timely_decisions"],
                            "methods":rows, "rpc_median_ms":j["phase_latency_ms"]}}
    if (not other["passed"] or other["restoration_errors"] or not other["fault-scope.restored"]["restored"]
            or not other["frozen_implementation_matches"] or other["plan"]["horizon_ms"] != 30000
            or other["plan"]["outcome_policy"] != "observed-pending-v2"):
        raise ValueError("Unverified comparison campaign")
    for run, r in other["runs"].items():
        if (not r["passed"] or not r["coverage"]["verified"] or not r["decision_emissions_after_plan"]
                or not r["effect_and_recovery"]["effect_and_recovery_passed"]):
            raise ValueError("Unverified run " + run)
        methods = reduce_counts(r["method_metrics_30s"])
        for m, v in r["method_metrics_30s"].items():
            if v["scorable_service_cutoffs"]/v["eligible_service_cutoffs"] != v["scorable_coverage"]:
                raise ValueError("Pooled coverage arithmetic differs")
            methods[m].update({k:v[k] for k in ("scorable_service_cutoffs", "eligible_service_cutoffs", "scorable_coverage")})
        results[run] = {"partition":r["partition"],"target":r["target"],"decisions":r["prospective_decisions"],
                        "methods":methods,"independently_matched_calls":r["coverage"]["matched_completions"]}
    return results


def check_labels():
    evidence = read_json(ROOT / "docs/evidence/CCT-10-validation-20261128.json")
    relative = "runs/" + LABEL_RUN + "/heldout-label-validation.json"
    path = ROOT / "data/recorded/cct-validation-20261128-04" / relative
    digest = sha256(path.read_bytes()).hexdigest()
    if evidence["artifact_hashes"][relative] != digest:
        raise ValueError("Historical label artifact differs from its original manifest")
    record = read_json(path)
    counts = Counter()
    for frame in record["timeline"]:
        native, reference = frame["native_rule_labels"], frame["independent_reference_labels"]
        if native.keys() != reference.keys():
            raise ValueError("Label rosters differ")
        for s, label in native.items():
            actual = reference[s]
            if "unknown" in (label, actual):
                counts["unknown_or_censored"] += 1
            elif actual == label:
                counts["true_positive" if label == "affected" else "true_negative"] += 1
            else:
                counts["false_positive" if label == "affected" else "false_negative"] += 1
    if counts != record["counts"] or record["run_id"] != LABEL_RUN:
        raise ValueError("Historical label counts differ")
    return {"run_id":LABEL_RUN,"file_sha256":digest,"counts":dict(counts),"frames":len(record["timeline"]),
            "retrospective_label_f1":2*counts["true_positive"]/(2*counts["true_positive"]+counts["false_negative"]+counts["false_positive"])}


def fixture_comparison(directory):
    spans, windows, split = fixture()
    cal = fit(windows, split, {"synthetic-train":[BASE, BASE + 30000]})
    pred = predict(spans, windows, "synthetic-test", SERVICES, BASE + 30000, cal, near_limit=True)
    write_json(directory / "prediction.json", pred)
    write_json(directory / "invented-windows.json", windows)
    write_json(directory / "calibration.json", cal)
    policies = {}
    for pending in (False, True):
        outcome = evaluate(pred, windows, cal, "invented fixture windows", "paymentservice", cal, pending)
        policy = outcome["outcome_unknown_policy"]
        write_json(directory / (policy + ".json"), outcome)
        policies[policy] = {f["method"]:{k:f[k] for k in ("tp","fp","fn","f1","coverage","actual_new","predicted_new")}
                            for f in outcome["forecasts"] if f["horizon_ms"] == 30000}
    return {"run_id":pred["run_id"], "synthetic":pred["synthetic"], "eligible":pred["eligible"],
            "independent_measured_labels":False,"policies":policies,
            "lead_time_scope":"Offline execution against invented event times. No real warning lead time."}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--shared-receipt", type=Path,
                   default=ROOT / "docs/evidence/CCT-10-near07-partial-20261128.json")
    p.add_argument("--output",type=Path,required=True)
    args = p.parse_args()
    other = ROOT / "docs/evidence/CCT-near-limit-fresh-20261128.json"
    shared = read_json(args.shared_receipt)
    output = {
        "scope":"Scoring-source inspection, published count arithmetic and controlled synthetic replay.",
        "raw_fresh_predictions_and_reference_windows_replayed":False,
        "receipt_sha256":{p.name:sha256(p.read_bytes()).hexdigest() for p in (other,args.shared_receipt)},
        "measured":measured_results(shared,read_json(other)),
        "retrospective":check_labels(),
        "synthetic":fixture_comparison(args.output / "synthetic"),
    }
    write_json(args.output / "results.json",output)
    print(args.output / "results.json")


if __name__ == "__main__":
    main()
