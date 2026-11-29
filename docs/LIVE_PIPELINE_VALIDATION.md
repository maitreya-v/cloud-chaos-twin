# Continuous ingestion and processing delay

`scripts/live_pipeline_check.py` validates a bounded live path separately from
the controlled forecast trials. It requires a passed/restored campaign and no
remaining fault. Implementation alone is not a successful live measurement;
use the saved runtime receipt for results.

The test creates a dedicated digest-pinned Kafka 3.9.1 broker on Docker's private
kind network. A second listener is published only on host loopback for Spark.
There is no public listener or shared broker reuse. All four project topics use
broker LogAppendTime. The volume is retained when the broker is stopped.

The owner saves the Collector ConfigMap and Deployment template, validates a
temporary Kafka exporter, and restarts only the Collector. The Jaeger, Prometheus
and selected-log exporters remain configured. Native live traces and span-derived
metrics reach Kafka directly. Selected redacted frontend/checkout stdout events
and fresh pod gauges are relayed over OTLP during nonoverlapping live intervals;
their original event and actual observation timestamps are preserved. This is
not pre-recorded telemetry replay or native application OTLP log instrumentation.

A low-rate two-minute shopping probe produces browse/cart/checkout traffic.
Spark Structured Streaming consumes Kafka while traffic is running. Each bounded microbatch collects at most 256 Kafka messages for normalization in the driver; Spark reads Kafka and writes Parquet. Each
microbatch uses the existing normalization contract and writes raw messages and
normalized spans, metrics and logs to Parquet. It also publishes revisable five-second service and dependency-edge windows, retaining spans across microbatches so late parents can resolve a caller relationship. First publication and latest observed revision delay are measured separately. These observed-so-far features keep `complete=false` and do not assert healthy labels or finalized independent coverage. A batch is published by directory
rename, with a receipt recording actual post-write time, partition offsets,
physical counts, duplicates and event-to-commit/broker-to-commit delay.
The source capture identity describes the shared Collector window, not exclusive
attribution of every background trace or cumulative metric to the shopping probe.

The check requires at least three commits during active traffic and nonzero
records in all three signals. After source shutdown it reconciles every Kafka
partition offset against physical Parquet, checks normalized identity uniqueness,
and restarts from the same checkpoint. Committed data must remain byte-for-byte
unchanged. This demonstrates a normal checkpoint restart; it does not claim all
possible mid-write crash or distributed failure cases have been tested.

Native event timestamps remain unchanged. The raw `available_ms` includes broker
and processing observation time; consumers must also apply the corresponding
batch receipt's `persisted_ms`. Event-to-commit delay includes SDK batching,
Collector buffering, Kafka, stream scheduling and Parquet writes. Absolute timing
also depends on the host/VM clocks. Negative delay observations cause failure.
No live prediction or health-completeness flag is fabricated from ingestion alone.

The bounded workload stops on shopping failure, pod identity/readiness/restart
changes or insufficient node headroom. Cleanup restores exact original Collector
settings, removes the owned probe, closes owned forwarding processes and stops
the dedicated broker. The test runs separately from fault collection so Spark/broker load
does not contaminate its measurements.

On the prepared owner host, activate `.local/env` and the Java/Python runtime in
`.local/pipeline-runtime/env`, then use:

```sh
.local/pipeline-venv/bin/python scripts/live_pipeline_check.py \
  --run-id cct-probe-live-UNIQUE \
  --after-campaign outputs/validation/RESTORED_CAMPAIGN
```

The stream is also independently runnable with `python -m processing.live` and
its required broker/run/output arguments. Write `STOP` in its output directory
only after source shutdown to drain all available records before stopping.

The implementation uses Spark 4.0.1's documented
[Structured Streaming APIs](https://spark.apache.org/docs/4.0.1/streaming/apis-on-dataframes-and-datasets.html)
and [Kafka connector](https://spark.apache.org/docs/4.0.1/streaming/structured-streaming-kafka-integration.html).
Results describe this local capture load; they are not a multi-host scaling or
maximum-throughput benchmark, or proof of loss-free collection before Kafka.

The normalizer accepts omitted empty repeated fields in Collector JSON, as specified by the [ProtoJSON format](https://protobuf.dev/programming-guides/json/). Empty groups produce no fabricated records. `scripts/verify_live_capture.py` independently rereads raw offsets, recomputes physical record hashes and reconstructs the final observed service-window counts, errors and p95.
