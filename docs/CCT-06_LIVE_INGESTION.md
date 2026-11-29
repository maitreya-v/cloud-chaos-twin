# Continuous pod-gauge ingestion — November 28, 2026

A later [November 29 application capture](LIVE_PIPELINE_VALIDATION.md#measured-acceptance--november-29-2026) measured live traces, selected logs and revisable service/edge feature publication. The results below retain the original pod-gauge scope.

Two bounded live runs collected readiness and restart gauges from all eleven
Boutique components on the shared cluster. A read-only Kubernetes connection
over Tailscale supplied a pod list approximately every two seconds. The local
producer sent one OTLP resource group per pod to Kafka 3.9.1. Spark 4.0.1
Structured Streaming consumed new offsets continuously and committed normalized
metric rows to Parquet. This is separate from the existing finite replay.

| Run suffix | Samples | Kafka messages | Persisted metrics | Median observation → Parquet | p95 observation → Parquet |
| --- | ---: | ---: | ---: | ---: | ---: |
| `20261128-01` | 30 | 330 | 660 | 1,991.803 ms | 5,430.692 ms |
| `20261128-02` | 30 | 330 | 660 | 1,287.876 ms | 4,019.924 ms |

Full run IDs begin `cct-live-gauges-`. The first-to-last observation intervals
were 57.935 and 57.928 seconds. Each run committed 28 nonempty batches. The
second run's median/p95 observation-to-producer-acknowledgement delay was
21.102/45.092 ms. Its API-read median/p95 was 208.576/378.171 ms, measured
separately before the observation timestamp.

Both runs reconciled every acknowledged Kafka offset and all 660 metric
identities/content hashes. Each stopped and restarted its streaming query from
the same checkpoint without writing additional rows. A subsequent independent
read recomputed content hashes from the actual Parquet values and matched each
run's original content digest. The [sanitized receipt](evidence/CCT-06-live-gauges-20261128.json)
retains both results, provenance and artifact hashes. Raw per-batch receipts,
offsets, checkpoint files and Parquet remain under ignored `outputs/pipeline/`.

## Reproduction

Use Python 3.11 and Java 17 or later supported by the pinned Spark version.
The measured host used Python 3.11.14 and Java 21 on an eight-core ARM64 Mac.
Use an isolated local broker with no other publishers. Select fresh run IDs
and output directories; an existing output is never overwritten.

```sh
python3.11 -m venv .venv
.venv/bin/python -m pip install -r ingestion/requirements.txt -r processing/requirements-verify.txt
docker compose -p cct-finish -f ingestion/compose.yaml up -d --wait
.venv/bin/python -m processing.live_benchmark outputs/pipeline/live-gauges-new \
  --kubeconfig /path/to/project-kubeconfig \
  --run-id cct-live-gauges-new --samples 30 --interval 2 --trigger 2
docker compose -p cct-finish -f ingestion/compose.yaml stop
```

Only `get pods` in `cct-app` is required on Kubernetes. The benchmark creates no
cluster resources and injects no faults. Spark's first execution downloads its
pinned Kafka connector. Startup/warm-up batches remain in the latency results;
slow batches are not discarded. The first measurement used the initial
implementation; the second additionally saved implementation hashes. Its exact
capture implementation is retained locally alongside the run. The final
verifier additionally recomputes persisted values' hashes.

## Interpretation

Event time here is the local time at which the pod-list response was observed,
not the time a pod changed state. Observation-to-Parquet latency uses that same
Mac's clock and includes publishing, Kafka queuing, the streaming trigger,
normalization, Parquet writing and atomic directory publication. Broker-derived
delays additionally depend on Docker's clock. API-read time is excluded from
observation-to-Parquet and reported separately.

Normalization runs in the bounded `foreachBatch` driver callback; Spark reads
Kafka and writes Parquet. This low-volume measurement establishes neither
distributed normalization throughput nor a maximum sustainable input rate.
The restart check is a clean query restart, not a crash-recovery guarantee.
Unexpected repeated batches fail closed and require a fresh output directory.

This closes a live measurement for the pod-gauge path. Application traces/logs,
Collector-to-Kafka export, derived five-second feature publication and forecasting
through the streaming pipeline remain unmeasured. Readiness/restart gauges do
not supply independent request coverage or calibrated health labels.
