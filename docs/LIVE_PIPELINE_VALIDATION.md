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

## Measured acceptance — November 29, 2026

Run `cct-probe-live-20261129-03` passed from source `bf65409` on the owner host.
The first two attempts remain failed, with separate receipts: one exposed a
cleanup-handler variable collision and the other an empty-array ProtoJSON
compatibility error. Both restored the shared application; neither is counted as
a successful measurement. Corrections were committed before the successful run.

The successful capture reconciled all 168 Kafka messages against physical
Parquet and recomputed all 10,071 normalized identities/content hashes. There
were 29 nonempty commits, including 24 while the shopping workload was active.
The checkpoint restart left all committed files byte-identical. The final 267
observed service windows were independently reconstructed from saved SERVER
spans; a separate ancestry walk also reproduced all 325 final edge windows. Collector settings were restored exactly and the private broker stopped.

| Signal | Saved rows | Event → Parquet median | Event → Parquet p95 | Broker → Parquet p95 |
| --- | ---: | ---: | ---: | ---: |
| Traces | 8,355 | 9.758 s | 13.297 s | 8.900 s |
| Metrics | 772 | 6.325 s | 9.331 s | 8.855 s |
| Selected logs | 944 | 14.031 s | 20.186 s | 8.899 s |

During the workload, service features covered 230 distinct observed windows and
edge features covered 299. Each signal had 22 nonempty feature publications
before traffic ended. First-publication median/p95 was 4.231/9.567 seconds after
window end for service features and 7.099/9.621 seconds for edges. The latest
observed revision p95 was 12.099 and 13.072 seconds respectively. A later arrival
can still revise a window; this does not certify finalization or completeness.

The [public receipt](evidence/CCT-live-application-pipeline-20261129.json) records
full-precision results, source hashes, independent verification and failed-run
hashes. Raw offsets, normalized values, feature snapshots, checkpoints and
source/restore settings stay under ignored `outputs/live-pipeline/`.

```sh
.local/pipeline-venv/bin/python scripts/verify_live_capture.py \
  outputs/live-pipeline/cct-probe-live-20261129-03
```

This closes the bounded live application trace/log processing and observed
feature-publication measurement. The forecast experiments still use the
independently verified direct-query path. These pipeline measurements must not
be used as an assertion that every SDK event arrived, or that the earlier
26.318-second warning would retain that lead through Kafka and Spark.
