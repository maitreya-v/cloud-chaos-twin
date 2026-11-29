"""Commit native OTLP spans for deadline-sensitive decisions on the local Spark driver."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import time

from ingestion.contract import TOPICS, digest
from processing.live import parse_live
from processing.replay import CONNECTOR, SCHEMAS


def clock_ms():
    return (time.time_ns() + 999999) // 1000000


def file_hash(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest() if hasattr(hashlib, "file_digest") else hashlib.sha256(source.read()).hexdigest()


def atomic_json(path, value):
    temporary = path.with_suffix(".partial")
    temporary.write_text(json.dumps(value, separators=(",", ":"), allow_nan=False) + "\n")
    temporary.replace(path)


def schema(fields):
    import pyarrow as pa
    types = {"string": pa.string(), "long": pa.int64(), "integer": pa.int32(),
             "boolean": pa.bool_(), "double": pa.float64()}
    return pa.schema([(name, types[kind]) for name, kind in (item.strip().split() for item in fields.split(","))])


class TraceSink:
    """Directory publication is atomic. A retried batch must have exactly the same input."""
    def __init__(self, root, capture):
        import pyarrow.parquet as pq
        self.root = root
        self.capture = capture
        self.raw_schema = schema("topic string, partition integer, offset long, timestampType integer, value string, broker_ms long")
        self.span_schema = schema(SCHEMAS["spans"] + ", kafka_topic string, kafka_partition integer, kafka_offset long, batch_seen_ms long")
        self.known = {}
        for directory in sorted(root.glob("batch-*")):
            receipt = json.loads((directory / "commit.json").read_text())
            if file_hash(directory / "spans.parquet") != receipt["spans_sha256"]:
                raise ValueError("Persisted span batch changed")
            for row in pq.read_table(directory / "spans.parquet", columns=["identity", "content_hash"]).to_pylist():
                self.known[row["identity"]] = row["content_hash"]

    def commit(self, rows, batch_id):
        import pyarrow as pa
        import pyarrow.parquet as pq
        if not rows:
            return
        seen = clock_ms()
        raw = sorted((row.asDict() for row in rows), key=lambda r: (r["partition"], r["offset"]))
        fingerprint = digest(raw)
        dest = self.root / f"batch-{batch_id:06d}"
        if dest.exists():
            if json.loads((dest / "commit.json").read_text())["input_sha256"] != fingerprint:
                raise ValueError("Retry input differs from the committed batch")
            return
        pending = {}
        spans = []
        for row in rows:
            if row.topic != TOPICS["traces"] or row.timestampType != 1:
                raise ValueError("Expected the append-time project trace topic")
            for _, span in parse_live(row, self.capture, seen):
                key, value = span["identity"], span["content_hash"]
                previous = pending.get(key, self.known.get(key))
                if previous is not None:
                    if previous != value:
                        raise ValueError("Conflicting native span identity")
                    continue
                pending[key] = value
                spans.append(span)
        if len(pending) + len(self.known) > 1000000:
            raise ValueError("Local study exceeded its bounded span capacity")
        staging = self.root / f".pending-{batch_id:06d}"
        if staging.exists():
            shutil.rmtree(staging)
        staging.mkdir()
        pq.write_table(pa.Table.from_pylist(raw, schema=self.raw_schema), staging / "raw.parquet")
        pq.write_table(pa.Table.from_pylist(spans, schema=self.span_schema), staging / "spans.parquet")
        atomic_json(staging / "commit.json", {"batch": batch_id, "capture": self.capture,
                    "messages": len(raw), "spans": len(spans), "input_sha256": fingerprint,
                    "spans_sha256": file_hash(staging / "spans.parquet"), "prepared_ms": clock_ms()})
        staging.rename(dest)
        self.known.update(pending)


class CommittedTraces:
    """Remember the actual first read time of every immutable local batch."""
    def __init__(self, root, capture):
        self.root = root
        self.capture = capture
        self.observed = {}
        self.by_trace = {}
        self.latest_end = {}

    def refresh(self):
        import pyarrow.parquet as pq
        for directory in sorted(self.root.glob("batch-*")):
            if directory.name in self.observed:
                continue
            receipt = json.loads((directory / "commit.json").read_text())
            path = directory / "spans.parquet"
            if receipt["capture"] != self.capture or file_hash(path) != receipt["spans_sha256"]:
                raise ValueError("Span batch failed identity or digest verification")
            rows = pq.read_table(path).to_pylist()
            observed = clock_ms()
            if observed < receipt["prepared_ms"] or len(rows) != receipt["spans"]:
                raise ValueError("Invalid batch availability or row count")
            for row in rows:
                trace = row["trace_id"]
                row["available_ms"] = max(observed, row["available_ms"])
                self.by_trace.setdefault(trace, []).append(row)
                self.latest_end[trace] = max(self.latest_end.get(trace, 0), row["end_ns"])
            self.observed[directory.name] = observed
        oldest = (clock_ms() - 80000) * 1000000
        for trace in [t for t, end in self.latest_end.items() if end < oldest]:
            del self.by_trace[trace], self.latest_end[trace]

    def select(self, record):
        traces = {s["trace_id"] for s in record["native_servers"]}
        return [row for trace in traces for row in self.by_trace.get(trace, ())]


def main():
    from pyspark.sql import SparkSession, functions as F
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", required=True)
    parser.add_argument("--capture", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    root = args.output.resolve()
    root.mkdir(exist_ok=True, parents=True)
    settings = {"capture": args.capture, "bootstrap": args.bootstrap, "topic": TOPICS["traces"], "connector": CONNECTOR}
    path = root / "settings.json"
    if path.exists() and json.loads(path.read_text()) != settings:
        raise ValueError("Existing checkpoint belongs to another stream")
    atomic_json(path, settings)
    sink = TraceSink(root, args.capture)
    spark = (SparkSession.builder.master("local[2]").appName("CCTCertifiedTraces")
             .config("spark.jars.packages", CONNECTOR).config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    stream = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", args.bootstrap)
              .option("subscribe", TOPICS["traces"]).option("startingOffsets", "earliest")
              .option("maxOffsetsPerTrigger", "256").option("failOnDataLoss", "true").load()
              .select("topic", "partition", "offset", "timestampType",
                      F.col("value").cast("string").alias("value"), F.unix_millis("timestamp").alias("broker_ms")))
    def persist(frame, batch_id):
        sink.commit(frame.collect(), batch_id)
    query = (stream.writeStream.foreachBatch(persist).option("checkpointLocation", str(root / "checkpoint"))
             .trigger(processingTime="500 milliseconds").start())
    try:
        atomic_json(root / "READY", {"ready_ms": clock_ms()})
        while not (root / "STOP").exists():
            if query.exception():
                raise query.exception()
            time.sleep(.2)
        query.processAllAvailable()
        if query.exception():
            raise query.exception()
    finally:
        query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
