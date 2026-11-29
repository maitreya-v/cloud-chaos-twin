"""Produce an independent frame, then predict exclusively from committed native data."""
from collections import defaultdict
import json
import math
import time

from analytics.forecast import predict
from analytics.timing import add_forecasts
from observability.coverage import proofs_for_windows, reconcile
from observability.live_windows import LiveWindows
from observability.reference import PORTS
from processing.certified import certify, make_certificate
from processing.trace_stream import atomic_json, clock_ms


class PipelineWindows(LiveWindows):
    def __init__(self, reader, calibration, model, stream):
        super().__init__()
        self.reader = reader
        self.native_calibration = calibration
        self.model = model
        self.stream = stream
        self.certified_spans = {}

    def produce(self, end):
        after = self.reference.counters()
        entries = self.archive.entries.copy()
        starts = list(self.context["begins"].copy().values())
        ledger = self.reference.slice_observations(self.before, after)
        pairs = reconcile(entries, starts, self.before, after, ledger, trace_cutoff_ms=end, caches=self.caches)
        groups = defaultdict(list)
        for pair in pairs:
            if (end - 5000) * 1000 <= pair["native_end_us"] < end * 1000:
                groups[pair["service"]].append(pair)
        rows = []
        for service, values in sorted(groups.items()):
            durations = sorted(v["native_duration_us"] for v in values)
            rows.append(dict(run_id=self.run, service=service, start_ms=end-5000, end_ms=end,
                             requests=len(values), errors=sum(v["error"] for v in values),
                             p95_ms=durations[math.ceil(.95*len(durations))-1]/1000,
                             available_ms=max(end, max(v["reference_seen_ms"] for v in values)),
                             ready=None, restart_delta=None, complete=False))
        proofs = proofs_for_windows(self.run, rows, pairs, f"certificates/{end}.json")
        samples = []
        with self.pod_path.open() as source:
            for line in source:
                if line.endswith("\n"):
                    row = json.loads(line)
                    if row["seen_ms"] >= end - 8000:
                        samples.append(row)
        joined = self.join_helper.join(rows, samples, proofs, self.run)
        if {r["service"] for r in joined} != set(PORTS) or not all(r["complete"] for r in joined):
            raise ValueError("Independent five-second frame lacks full coverage/readiness")
        parents = {row["trace_id"]: row["external_parent"] for row in starts}
        return make_certificate(self.run, end, pairs, joined, samples, parents, clock_ms(), after)

    def attempt(self, end):
        if self.stream.poll() is not None:
            raise RuntimeError("Spark trace stream stopped during observation")
        self.reader.refresh()
        path = self.directory / "certificates" / f"{end}.json"
        if not path.exists():
            path.parent.mkdir(exist_ok=True)
            atomic_json(path, self.produce(end))
        record = json.loads(path.read_text())
        received = clock_ms()
        inputs = self.reader.select(record)
        cutoff = max(received, clock_ms())
        frame = certify(inputs, record, self.reader.capture, cutoff, received)
        # Timestamp the actual availability of the newly computed inputs.
        ready = clock_ms()
        if ready // 5000 * 5000 != end:
            raise ValueError("Certified inputs arrived after their window")
        for row in frame["window_rows"]:
            row["available_ms"] = max(ready, row["available_ms"])
        spans = {k: v for k, v in self.certified_spans.items() if v["end_ns"] >= (ready-60000)*1000000}
        for row in frame["spans"]:
            key = row["trace_id"], row["span_id"]
            if key not in spans:
                spans[key] = dict(row, available_ms=max(ready, row["available_ms"]))
        windows = self.windows + frame["window_rows"]
        while time.time_ns() // 1000000 < ready:
            time.sleep(.001)
        decision_cutoff = time.time_ns() // 1000000
        if decision_cutoff // 5000 * 5000 != end:
            raise ValueError("Prediction cutoff missed its current frame")
        base = predict(list(spans.values()), windows, self.run, list(PORTS), decision_cutoff,
                       self.native_calibration, horizons=(30000,), near_limit=True)
        prediction = add_forecasts(base, windows, self.native_calibration, self.model, horizons=(30000,))
        prediction.update(mode="live-certified-parquet", observation_frame_end_ms=end,
                          source_capture_id=self.reader.capture, record_observed_ms=received,
                          certified_available_ms=ready, observation_verified_at_ms=record["verified_at_ms"],
                          coverage_record_sha256=frame["coverage_record_sha256"],
                          committed_input_sha256=frame["committed_input_sha256"])
        if prediction["emitted_at_ms"] >= end + 5000:
            raise ValueError("Computation finished after its current decision deadline")
        self.certified_spans = spans
        self.windows = windows
        self.frames.append({"end_ms": end, "window_rows": frame["window_rows"]})
        self.predictions.append(prediction)
        with (self.directory / "prospective-decisions.jsonl").open("a") as output:
            output.write(json.dumps(prediction, separators=(",", ":")) + "\n")

    def close(self):
        result = super().close()
        atomic_json(self.directory / "certified-frames.json", self.frames)
        atomic_json(self.directory / "batch-first-read-ms.json", self.reader.observed)
        return result
