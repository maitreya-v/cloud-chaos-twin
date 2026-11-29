"""Verify the published replication packet and independently rebuild its three evaluations."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import sys
import tempfile
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from analytics.campaign_compare import build

PACKET_SHA256 = "5a687e3815e5d6ca797106eb9db19f9c3a88ce6ce25efb5791fd6d573f4fa7b3"
PUBLISHED = ROOT / "docs/evidence/CCT-10-forecast-replication-20261128.json"


def digest(stream):
    result = hashlib.sha256()
    for block in iter(lambda: stream.read(1024 * 1024), b""):
        result.update(block)
    return result.hexdigest()


def verify(packet):
    with packet.open("rb") as source:
        if digest(source) != PACKET_SHA256:
            raise ValueError("Packet differs from the published SHA-256")
    published = json.loads(PUBLISHED.read_bytes())
    with ZipFile(packet) as archive, tempfile.TemporaryDirectory() as scratch:
        manifest = json.loads(archive.read("manifest.json"))
        entries = manifest["files"]
        sums = dict(line.split("  ", 1)[::-1] for line in archive.read("SHA256SUMS").decode().splitlines())
        names = set(archive.namelist())
        if (len(names) != len(archive.infolist()) or names != set(sums) | {"SHA256SUMS"}
                or names != set(entries) | {"manifest.json", "SHA256SUMS"}):
            raise ValueError("Packet and manifest inventories differ")
        for name, expected in sums.items():
            info = archive.getinfo(name)
            with archive.open(info) as source:
                actual = digest(source)
            if actual != expected or (name in entries and
                    entries[name] != {"sha256": actual, "bytes": info.file_size}):
                raise ValueError("Checksum or size differs for " + name)
        if manifest["experiment_source_commit"] != published["experiment_source_commit"]:
            raise ValueError("Frozen source commit differs")

        # Only these known files enter the scorer. Logs and raw trace payloads stay in the ZIP.
        required = ["receipt.json", "near-limit-plan.json", "calibration.frozen.json"]
        for run in published["runs"]:
            for filename in ("receipt.json", "near-limit-evaluations.v2.json",
                             "prospective-decisions.jsonl", "reference-service-windows.reviewed.json"):
                required.append(f"runs/{run['run_id']}/{filename}")
        campaign = Path(scratch) / "campaign"
        for relative in required:
            output = campaign / relative
            output.parent.mkdir(parents=True, exist_ok=True)
            with archive.open("campaign/" + relative) as source, output.open("xb") as dest:
                shutil.copyfileobj(source, dest)
        rebuilt = build(campaign, ROOT)
    if (rebuilt["plan"] != published["plan"] or rebuilt["evaluation_sha256"] != published["evaluation_sha256"]
            or [r["run_id"] for r in rebuilt["runs"]] != [r["run_id"] for r in published["runs"]]):
        raise ValueError("Plan, held-out run IDs or evaluation hashes differ")
    summary = []
    for actual, expected in zip(rebuilt["runs"], published["runs"]):
        expected_methods = {m["method"]: m for m in expected["methods"]}
        if ({m["method"] for m in actual["methods"]} != set(expected_methods) or
                any(actual[k] != expected[k] for k in ("partition", "outcome_policy", "horizon_ms"))):
            raise ValueError("Scoring scope differs")
        for method in actual["methods"]:
            public = expected_methods[method["method"]]
            if any(public[key] != value for key, value in method.items()):
                raise ValueError(f"Rebuilt score differs for {actual['run_id']} / {method['method']}")
        candidate = next(m for m in actual["methods"] if m["method"] == "near_limit")
        summary.append(dict(run_id=actual["run_id"], partition=actual["partition"],
                            **{k: candidate[k] for k in ("tp", "fp", "fn", "micro_f1", "mean_cutoff_f1",
                               "scorable_service_cutoffs", "eligible_service_cutoffs", "signed_warning_ms")}))
    return dict(campaign=published["campaign"], source_commit=manifest["experiment_source_commit"],
                packet_sha256=PACKET_SHA256, checksum_entries_verified=len(sums),
                all_six_methods_reproduced_per_run=True, near_limit_by_run=summary,
                evaluation_sha256=rebuilt["evaluation_sha256"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("packet", type=Path)
    args = parser.parse_args()
    print(json.dumps(verify(args.packet), indent=2, sort_keys=True))
