# Cloud Chaos Twin

Cloud Chaos Twin follows a shopping request across Online Boutique’s ten application services, measures what changes during a controlled network delay, and tests whether that evidence gives an operator 30 seconds of advance warning.

**The frozen near-limit rule warned on the storefront 26.318 seconds before independently confirmed impact.** On that held-out catalog trial it recorded one correct prediction, three false positives and fourteen misses (micro F1 0.1053). The companion test and all five baselines scored 0.0. The saved demo shows how the team reconstructed service calls and verified recovery. [Replication and scoring receipts](docs/CCT-10_FORECAST_REPLICATION.md)

[PowerPoint with presenter notes](docs/submission/Cloud-Chaos-Twin-Slides.pptx) · [Three-slide PDF](docs/submission/Cloud-Chaos-Twin-Slides.pdf) · [Five-minute talk and Q&A](docs/submission/speaker-notes.md) · [Technical report](docs/submission/Cloud-Chaos-Twin-Report.pdf) · [Forecast audit with file hashes](docs/CCT-10_FORECAST_AUDIT.md)

## Reproduce the saved experiment

Git and Python 3.9+ are sufficient for the public demo, tests and forecast audit. The corrected submission snapshot is the tag `submission-2026-11-28-v2`. The SHA printed below identifies its exact source revision. Run from a fresh checkout.

```sh
git clone --branch submission-2026-11-28-v2 https://github.com/maitreya-v/cloud-chaos-twin.git
cd cloud-chaos-twin
git rev-parse HEAD
python3 -m cct check
python3 -m unittest discover -s tests
python3 -m analytics.saved_run
diff -ru docs/demo outputs/cct11-demo
python3 scripts/audit_30s.py --output outputs/forecast-audit
```

Open `outputs/cct11-demo/index.html` locally. The demo uses the original independent labels for `cct-probe-cct10-test-20261128c-02`; it checks the file against the campaign SHA-256 before displaying it. A successful diff produces no output. The forecast audit covers the earlier shared-PC and catalog/shipping comparisons and writes per-method counts, receipt hashes and a synthetic control to `outputs/forecast-audit/`. An archived copy of the previously verified demo is also available. [Saved-run guide](docs/CCT-11_SAVED_RUN.md) · [Archived verification](docs/evidence/CCT-11-detail-verification-20261128.json)

## What the experiments establish

| Question | Result | Evidence |
| --- | --- | --- |
| Can we recover the shopping paths? | Three live examples verified all 15 expected journey relationships, four for browse, two for cart and nine for checkout. On three synthetic fixtures, direct server-parent matching recovered 0 of 15, and walking span ancestry recovered 15 of 15. | [Journey verification](docs/CCT-03_TRACING_ROLLOUT.md) · [Fixture benchmark](observability/fixture.py) |
| Can we see a fault and its recovery? | In the saved catalog trial, median caller RPC latency was 0.274 ms before injection, 106.930 ms during the delay and 0.282 ms after recovery. Fresh held-out tests also verified recovery on a second target, shipping, under the same delay mechanism. | [Saved measurements](docs/demo/summary.json) · [Catalog and shipping comparison](docs/CCT-10_FRESH_COMPARISON.md) |
| Do the health measurements agree? | Native spans and the independent proxy agreed in all 1,548 scorable service-windows across the original three trials. Another 52 of 1,600 remained unknown or censored. | [Original campaign receipt](docs/evidence/CCT-10-validation-20261128.json) |
| Did the forecasts give early warning? | The two new, reserved catalog tests scored near-limit micro F1 0.0000 and 0.1053. Their independent scorable coverage was 449/511 and 440/490 respectively. Each baseline scored 0.0 on both tests. Three earlier held-out tests had zero matches for every method. | [Replication and file hashes](docs/CCT-10_FORECAST_REPLICATION.md) · [Earlier comparisons](docs/CCT-10_FORECAST_AUDIT.md) |
| What does the pipeline process? | Recorded fault replay rebuilt 11 Parquet tables. Two continuous live pod-gauge trials each persisted 660 measurements. Observation-to-Parquet p95 was 5.43 s and 4.02 s. Continuous application traces, logs and forecast-feature latency remain unmeasured. | [Replay](docs/CCT-10_PIPELINE_REPLAY.md) · [Live gauges](docs/CCT-06_LIVE_INGESTION.md) |
| What did tracing cost? | Five-user workload p95 rose from 21 to 32 ms in one matched tracing-off/on pair. Both phases had zero failed requests. Replication is needed to estimate typical overhead. | [Paired overhead measurements](docs/CCT-04_PAIRED_OVERHEAD.md) |

## Architecture and execution path

1. The workload sends browse, cart and checkout requests with distinct trace IDs. The Collector receives service spans, Jaeger retains traces, and Prometheus scrapes request counters and duration histograms. A scoped reader captures selected logs and pod state.
2. The verifier follows span parents from each server span to its nearest server ancestor. This connects callers to callees across intermediate client spans. A separate proxy records requests during validation. Reconciliation checks coverage before health labels can be scored.
3. The experiment runner records requested, observed and recovered fault times. The forecaster sees only observations available by its decision cutoff. A separate evaluator checks eligible services against the independent outcomes over the following 30 seconds.
4. Kafka and Spark provide a replay path for recorded telemetry and a measured continuous path for pod gauges. The saved-run renderer joins the original controller events, journey checks and independent labels for one trial. The measured forecast campaigns used direct trace queries.

[Architecture](docs/ARCHITECTURE.md) · [Signal and timestamp contract](observability/CONTRACT.md) · [Scoring implementation](analytics/evaluate.py)

## Installation, verification and ownership

| Area | Project owner(s) | Source and reproduction |
| --- | --- | --- |
| ARM64 kind testbed, shopping workload and integration | Maitreya Vaghulade | [Host and pinned versions](docs/CCT-01_HOST_SETUP.md) · [Boutique deployment](docs/CCT-02_LOCAL_DEPLOYMENT.md) |
| Traces, metrics, selected logs, telemetry checks and saved demo | Merul Shah | [Monitoring setup and verifier](observability/README.md) · [Recorded demo](analytics/saved_run.py) |
| Kafka, Spark and Parquet | Param Shah | [Broker and recorded inputs](ingestion/README.md) · [Tables and cutoff rules](processing/README.md) |
| Bounded faults, experiment timing and recovery | Komalika Acharya | [Fault scope and recovery checks](docs/CCT-07_CHAOS_SETUP.md) · [Campaign runner](scripts/validate_cct10.py) |
| Graphs, health labels and forecasts | Mithil Bavishi (graphs and forecasts), with Merul Shah (health and forecast review) | [Analytics runbook](analytics/README.md) · [Fresh comparisons](docs/CCT-10_FRESH_COMPARISON.md) |

For the graph ablation run `python3 -m observability.fixture`. For the recorded Parquet audit, use Python 3.11, install `processing/requirements-verify.txt` and run `python3 -m observability.review_recorded`. The live gauge benchmark uses Kafka 3.9.1, Spark 4.0.1 and a supported Java runtime. The component guides specify dependencies, resource limits, run IDs and expected outputs. Original handoffs can contain private cluster metadata. The repository includes receipts, selected verified labels and a recorded pipeline replay under `outputs/pipeline/`. New outputs and private campaign archives stay outside the tracked submission. [Data and sharing guide](docs/SHARING.md)

To rebuild the report, slides and PowerPoint notes, install `docs/submission/requirements.txt` in a virtual environment and run `python3 docs/submission/build_pdfs.py`. The [editable report](docs/submission/report.md) and [speaker script](docs/submission/speaker-notes.md) accompany the slides. The earlier tag `merul-telemetry-2026-11-24` preserves the original telemetry milestone. [Project plan](docs/PROJECT_PLAN.md) · [Task and experiment history](docs/TEAM_TASKS.md)
