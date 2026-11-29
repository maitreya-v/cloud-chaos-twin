#!/usr/bin/env python3
"""Run a reserved healthy control and two catalog-delay trials with persisted-input forecasts."""
import argparse
import copy
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from analytics.heldout_validation import evaluate_labels, freeze
from analytics.timing import health_binding
from analytics.timing_evaluate import evaluate_timed
from observability.certified_windows import PipelineWindows
from observability.paired import get, quiescent, save, website_ready
from observability.reference_control import ReferenceSession
from observability.trace_session import TraceSession
from processing.trace_stream import CommittedTraces, file_hash
from scripts.cct10_pilot import run_protocol, utc
from scripts.validate_cct10 import load, phase_latency, read_windows, retained_training


def freeze_study(directory, training, token):
    image = load(ROOT / "configs/reference.local.lock.json")["image"]
    _, retained = retained_training(training, image)
    runs = [(f"cct-probe-eta-{token}-control", "healthy"),
            (f"cct-probe-eta-{token}-01", "fault"), (f"cct-probe-eta-{token}-02", "fault")]
    split = copy.deepcopy(retained["native"]["split"])
    model = load(ROOT / "configs/timing-model.candidate.json")
    split["validation"] = model["development_validation_runs"]
    split["test"] = [run for run, _ in runs]
    calibration = freeze(load(training/"service-windows.reviewed.json"),
                         load(training/"reference-service-windows.reviewed.json"), split, retained["native"]["healthy_intervals"])
    if health_binding(calibration["native"]) != model["health_binding_sha256"]:
        raise ValueError("Retained training differs from the timing model")
    for channel in ("native", "independent_reference"):
        if any(calibration[channel][key] != retained[channel][key] for key in ("latency_limits_ms", "calibration_sha256")):
            raise ValueError("Retained thresholds or training changed")
    for name, expected in model["source_sha256"].items():
        if file_hash(ROOT / name) != expected:
            raise ValueError("Development-frozen timing implementation differs: "+name)
    tracked = subprocess.check_output(["git", "ls-files", "analytics", "processing", "observability", "scripts",
                                       "workload", "ingestion", "configs", "CCT-10-Merul-Handoff-2026-11-26"],
                                      cwd=ROOT, text=True).splitlines()
    sources = {name: file_hash(ROOT/name) for name in tracked if name.endswith((".py", ".json"))}
    plan = {"frozen_at": utc(), "commit": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
            "runs": dict(runs), "health_split": split, "source_sha256": sources,
            "development_selection": model, "horizon_ms": 30000, "outcome_policy": "observed-pending-v2",
            "services": sorted(calibration["native"]["latency_limits_ms"]), "workload_workers": 32,
            "fault": "existing catalog-only 100 ms delay, 10 ms jitter, 30 seconds",
            "effect_rule": "unchanged caller median gate in validate_cct10.phase_latency",
            "graph": "certified service spans in the preceding 60 seconds",
            "acceptance": "Actual deadline, independent full-run reconciliation, successful journeys, effect/recovery for fault trials, exact restoration; report all scores including zeros."}
    save(directory/"plan.frozen.json", plan)
    save(directory/"calibration.frozen.json", calibration)
    save(directory/"model.frozen.json", model)
    return runs, image, calibration, model


def evaluate_run(path, run, mode, observer, calibration):
    native, independent = read_windows(path, run)
    save(path/"heldout-label-validation.json", evaluate_labels(native, independent, run, calibration))
    if observer.errors or not observer.predictions or not any(p["eligible"] for p in observer.predictions):
        raise ValueError("No eligible, timely certified predictions or observer failed")
    evaluations = [evaluate_timed(p, independent, calibration["native"], "independent finalized Envoy and HCM ledger",
                                  "productcatalogservice" if mode == "fault" else None,
                                  calibration["independent_reference"], True) for p in observer.predictions]
    save(path/"evaluations.json", evaluations)
    if mode == "fault" and not phase_latency(path)["effect_and_recovery_passed"]:
        raise ValueError("Catalog caller effect/recovery did not meet the frozen gate")
    return len(evaluations)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--campaign", required=True)
    parser.add_argument("--training", type=Path, required=True)
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z0-9]{5,14}", args.campaign):
        raise ValueError("Use a fresh short campaign identifier")
    if Path(os.environ.get("KUBECONFIG", "")).resolve() != ROOT/".local/kubeconfig":
        raise ValueError("Load the owner project environment")
    if subprocess.check_output(["git", "status", "--porcelain", "--untracked-files=no"], cwd=ROOT):
        raise ValueError("Commit study implementation before starting a fresh trial")
    for kind in ("networkchaos", "podchaos", "stresschaos"):
        if get(["get", kind, "-A", "-o", "json"])["items"]:
            raise ValueError("Another experiment is active")
    session = "cct-eta-"+args.campaign
    directory = ROOT/"outputs/certified-study"/session
    directory.mkdir(parents=True, exist_ok=False)
    training = args.training.resolve()
    runs, image, calibration, model = freeze_study(directory, training, args.campaign)
    original = load(training.parent.parent/"reference-state.json")["original_deployments"]
    reference = ReferenceSession(directory, session, image, original)
    stream = TraceSession(directory, session)
    receipt = {"session": session, "runs": {}, "passed": False, "restoration_errors": [],
               "plan_sha256": file_hash(directory/"plan.frozen.json")}
    try:
        print("Frozen study; starting private trace stream", flush=True)
        stream.start()
        print("Spark ready; installing independent reference", flush=True)
        reference.install()
        reference.connect()
        website_ready()
        quiescent()
        reader = CommittedTraces(stream.output, session)
        for run, mode in runs:
            path = directory/"runs"/run
            observer = PipelineWindows(reader, calibration["native"], model, stream.process)
            result = run_protocol(run, path, profile="balanced", mode=mode, reference=reference,
                                  observer=observer, target_service="productcatalogservice", workers=32)
            item = receipt["runs"][run] = {"capture_passed": result["passed"], "coverage": result.get("coverage_review"),
                                          "capture_error": result.get("error"), "mode": mode}
            save(directory/"progress.json", receipt)
            if not result["passed"] or not result.get("coverage_review", {}).get("verified"):
                raise ValueError("Capture or independent reconciliation failed: "+run)
            item["decisions"] = evaluate_run(path, run, mode, observer, calibration)
            save(directory/"progress.json", receipt)
        receipt["passed"] = True
    except BaseException as error:
        receipt["error"] = f"{type(error).__name__}: {error}"
        print(receipt["error"], flush=True)
    finally:
        for label, restore in (("reference", reference.restore), ("stream", stream.restore)):
            try:
                receipt["restoration_errors"].extend(restore())
            except Exception as error:
                receipt["restoration_errors"].append(f"{label}: {error}")
        try:
            website_ready()
            quiescent()
            receipt["boutique_ready"] = True
        except Exception as error:
            receipt["restoration_errors"].append(str(error))
        receipt["passed"] = bool(receipt["passed"] and not receipt["restoration_errors"])
        receipt["finished_at"] = utc()
        save(directory/"receipt.json", receipt)
        print(json.dumps(receipt), flush=True)
    return 0 if receipt["passed"] else 1


if __name__ == "__main__":
    def stop(*_):
        raise KeyboardInterrupt("Study interrupted")
    signal.signal(signal.SIGTERM, stop)
    sys.exit(main())
