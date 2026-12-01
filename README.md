# Cloud Chaos Twin

**From a slow shopping request to a reproducible fault experiment.**

Cloud Chaos Twin is a working experimental platform for studying failure propagation in microservices. It combines Online Boutique on Kubernetes, controlled chaos, distributed traces, service metrics, selected logs, Kafka/Spark processing and temporal graph analysis. A saved experiment connects the injected fault, observed service behavior and recovery so a reader can inspect how the result was obtained.

The project delivers **verified dependency reconstruction, reproducible telemetry processing and independently scored impact forecasts**. Its engineering contribution is the connection between these stages, supported by versioned inputs, timestamps, coverage checks and recorded recovery.

[Final report](docs/submission/Cloud-Chaos-Twin-Report.pdf) · [Presentation](docs/submission/Cloud-Chaos-Twin-Slides.pdf) · [Editable slides](docs/submission/Cloud-Chaos-Twin-Slides.pptx) · [Saved experiment](docs/demo/index.html) · [Evidence index](docs/evidence/CCT-final-documentation-20261201.json)

## Contributions and novelty

1. **A controlled fault-to-evidence workflow.** The experiment records the intervention and checks effects against a separate, untraced proxy and request counters. Fault timing, service health and warning accuracy each have their own evidence. This makes a propagation experiment auditable from shopping request through recovery.
2. **Dependency reconstruction across span ancestry.** A downstream SERVER span can point to a CLIENT span. Walking to the nearest SERVER ancestor recovers the caller relationship. In three constructed journey fixtures, this recovered 15/15 expected relationships, compared with 0/15 for direct SERVER-parent matching. Live checks separately verified browse 4/4, cart 2/2 and checkout 9/9. These are journey-specific relationships across a ten-service application. [Graph verification](docs/CCT-03_TRACING_ROLLOUT.md) · [Ablation implementation](observability/fixture.py)
3. **Temporal evaluation with explicit availability and independent outcomes.** Whole-run training/validation/test splits, frozen thresholds, actual emission times and scorable-service accounting make each forecast inspectable. The same platform supports recorded Kafka/Spark replay, bounded live processing and a portable real-run graph and health timeline. [Forecast protocol](docs/CCT-10_FORECAST_REPLICATION.md) · [Live processing](docs/LIVE_PIPELINE_VALIDATION.md)

The research contribution is a reproducible experimental integration for measuring temporal impact and evaluating warnings. Prior work on tracing, localization and forecasting provides the foundation. The report positions the implementation relative to Dapper, MicroRCA and Seer. [Related work and methods](docs/submission/report.md)

## Repository and frozen version

The repository is accessible at [maitreya-v/cloud-chaos-twin](https://github.com/maitreya-v/cloud-chaos-twin). The report, slides, editable report source and evidence receipts are under `docs/`.

| Artifact | Frozen identity and purpose |
| --- | --- |
| Primary implemented platform | `technical-completion-2026-11-29`, commit `2d812bb970c0df3417fdd900a5e489374033d041` |
| Earlier presentation snapshot | `submission-2026-11-28-v2`, commit `847f1d1f09b4c872673d19156b18f581ffdbb85f` |
| Slide deck used for this report | Uploaded on `main` at `711e41b09192c388bf67bfc66474ab575fdfa8ba`; exact PDF/PPTX hashes are in the evidence index |
| Timing extension | Separate [PR #28](https://github.com/maitreya-v/cloud-chaos-twin/pull/28), source `cbf214797ef9c22399e1634afdbcaafe0edea9e1`; its recorded follow-up results are identified separately |

The December 1 documentation revision uses existing measurements. It documents the recorded values without initiating application runs, experiments or tests. The evidence index identifies the original sources and their hashes.

## Architecture and execution path

```mermaid
flowchart LR
    W[Shopping workload] --> B[Boutique on Kubernetes]
    F[Scoped fault runner] --> B
    B --> O[OpenTelemetry Collector]
    O --> J[Jaeger and Prometheus]
    O --> K[Kafka]
    K --> S[Spark normalization]
    S --> P[Parquet tables]
    J --> G[Service graph and forecasts]
    P --> D[Saved analysis and demo]
    G --> D
    R[Independent proxy and pod observations] --> E[Coverage and outcome evaluation]
    F --> E
    G --> E
    E --> D
```

1. **Capture requests.** Browse, cart and checkout operations carry distinct W3C trace IDs. The Collector routes application spans to Jaeger, derives SERVER call metrics for Prometheus and receives selected logs. Pod observations provide readiness and restart changes.
2. **Reconstruct dependencies.** The verifier follows parent links within each trace to the nearest SERVER ancestor. It rejects contradictory identities and checks the expected journey relationships.
3. **Process telemetry.** Kafka separates traces, metrics, logs and experiment records into four topics. Spark normalizes explicit schemas, deduplicates identities, builds five-second windows and writes eleven Parquet tables. Raw experiment metadata is isolated from predictive features.
4. **Evaluate temporal impact.** The forecaster uses only observations available by its cutoff. A separate outcome channel supplies confirmed service onsets for the following 30 seconds. The saved demo combines the graph, fault timeline, labels and scores.

The primary frozen forecast campaigns use the verified direct-query path. The bounded live Kafka/Spark capture publishes revisable service and edge features. PR #28 adds the separate committed-Parquet timing path. Each result retains its execution path and source revision. [Source walkthrough](docs/submission/report.md) · [Data contracts](observability/CONTRACT.md) · [Table definitions](processing/README.md)

## Metrics, diagnosis and false positives

The professor asked how we identify faulty metrics, which metrics or services to inspect during a fault, and how we handle false positives. The implementation answers these questions through explicit signal selection, data checks and independent evaluation.

### Which metrics does the implementation choose?

| Signal | What it tells us | Implemented decision |
| --- | --- | --- |
| SERVER p95 latency | Slow service execution | Compare each service with twice its own median healthy training-window p95 |
| Error fraction | Failed requests | A fraction of at least 5% is a breach |
| Pod readiness and restart change | Availability and process disruption | Lost readiness or a positive restart delta is sufficient for an affected state |
| Request count and coverage | Whether latency/error evidence is usable | At least 20 requests per five-second window, complete request accounting and fresh pod evidence for the calibrated latency/error rule |
| Call edges, selected logs and resource observations | Dependency and diagnostic context | Support inspection, request matching and experiment resource gates |

The measured campaigns fitted separate native and reference latency limits from **59 qualifying healthy windows per service**. Two consecutive breaches confirm latency/error impact. Metric selection is explicit in code, and thresholds are fitted on healthy training runs. Automatic feature selection is future work. [Health rule](observability/health.py) · [Calibration](analytics/health.py)

### How do we distinguish an unreliable observation from a service problem?

Normalization preserves units and checks signal types, identities and finite values. Coverage review reconciles native calls with independent request records and counters. Missing, late or insufficiently sampled latency/error evidence remains `unknown`. A missing observation is never inserted as a healthy zero. Counter resets and missing metric points retain their recorded meaning. [Normalization](processing/normalize.py) · [Coverage checks](observability/coverage.py)

### Which service should we inspect when a fault occurs?

Start with affected services and the symptom that caused their label. The code supplies two investigation rankings, earliest observed anomaly and largest normalized anomaly, and the graph shows callers exposed to the affected dependency. Caller RPC duration helps reveal waiting outside a callee's own SERVER timer. Trace context, selected logs and pod state provide the supporting detail. These rankings guide investigation. Their output requires outcome verification before it supports a root-cause claim. [Forecast and root-ranking implementation](analytics/forecast.py)

### How are false positives handled and measured?

Coverage gates, adequate request counts, service-specific calibration and persistence checks are implemented safeguards. A warning is then scored against independent future health observations. Among scorable, cutoff-healthy services, a predicted service with no confirmed onset in the horizon counts as a false positive. Missed impacts, unknown outcomes and warning lead times are reported alongside it. The near-limit warning threshold is 0.8 of the frozen latency/error limit. It is an early-warning score whose measured accuracy is reported below. [Scoring](analytics/evaluate.py) · [Complete forecast comparison](docs/CCT-10_FORECAST_REPLICATION.md)

| Held-out near-limit run | TP / FP / FN | Micro F1 | Scorable / eligible |
| --- | --- | --- | --- |
| Catalog delay `20261128k-01` | 0 / 1 / 15 | 0.000000 | 449 / 511 |
| Catalog delay `20261128k-02` | 1 / 3 / 14 | 0.105263 | 440 / 490 |
| Packet loss `20261129a-01` | 1 / 11 / 21 | 0.058824 | 435 / 504 |
| Packet loss `20261129a-02` | 0 / 1 / 14 | 0.000000 | 441 / 506 |

All five baselines scored F1 0.0 in these tests. Counts represent service/cutoff pairs with overlapping horizons. The 26.318-second delay warning and 21.296-second loss warning preceded their fault requests, so their temporal matches alone cannot establish causal anticipation of the injected fault. These results make false positives visible and quantify the next forecasting improvement to pursue. [Delay evidence](docs/evidence/CCT-10-forecast-replication-20261128.json) · [Loss evidence](docs/evidence/CCT-packet-loss-validation-20261129.json)

The separately recorded timing extension scored F1 **0.032258 and 0.030303** on its two fresh tests, with **66 false-positive service/cutoff predictions** in the healthy control. Its source revision, run IDs and original file hashes are documented with the follow-up. This remains an experimental candidate. [Timing follow-up receipt](docs/evidence/CCT-timing-heldout-20261129.json)

## Results aligned with the presentation

| Deliverable | Recorded result | Evidence |
| --- | --- | --- |
| Shared testbed | Ten services plus Redis; 1,000 successful baseline requests and 46 checkouts | [Deployment receipt](docs/evidence/CCT-02-maitreya.json) |
| Journey reconstruction | 15/15 expected relationships; 4/4 browse, 2/2 cart, 9/9 checkout | [Tracing verification](docs/CCT-03_TRACING_ROLLOUT.md) |
| Fault and recovery | Catalog caller median 0.274 → 106.930 → 0.282 ms for a 100 ms, 30 s delay; two held-out loss trials also recovered | [Saved run](docs/demo/summary.json) · [Loss validation](docs/PACKET_LOSS_VALIDATION.md) |
| Independent health agreement | 1,548/1,548 scorable windows agreed; 52 additional windows remained unknown/censored | [Health-label evidence](docs/evidence/CCT-10-validation-20261128.json) |
| Recorded processing | Eleven Parquet tables; 3,683 fault-replay messages; identical logical hashes on rebuild | [Fault replay](docs/CCT-10_PIPELINE_REPLAY.md) |
| Local replay scale | 1.589, 15.449 and 139.446 messages/replay second at 1, 10 and 100 fixture runs; 1,900 unique spans at the largest scale | [Benchmark receipt](docs/evidence/CCT-05-06-benchmark.json) |
| Bounded live processing | 10,071 normalized records reconciled; 24 commits during shopping; clean restart retained committed files | [Live validation](docs/LIVE_PIPELINE_VALIDATION.md) |

The slide's approximately 87.8× processing headline describes the change across local synthetic batch sizes, including startup effects. It measures the recorded scale points on one machine. It does not establish multi-node scaling or an algorithmic speedup. Independent health agreement measures retrospective labeling, while forecast F1 measures future impact. The report retains these denominators and units.

## Environment and dependencies

| Use | Requirements |
| --- | --- |
| Public saved demo and JSON analysis | Git and Python 3.9+; Python standard library |
| Kafka/Spark replay | Python 3.11/3.12, Java 17, Docker Compose; `ingestion/requirements.txt` pins Spark 4.0.1 and kafka-python 2.2.15 |
| Physical Parquet audit | PyArrow 21.0.0 from `processing/requirements-verify.txt` |
| Live shared deployment | Docker, kind, kubectl, Helm and authorized individual Tailscale/Kubernetes access |
| Report PDF generation | ReportLab 4.4.9; no cluster, broker or experiment required |

The measured testbed used Apple M5 ARM64 with 16 GiB RAM, Kubernetes 1.36.4, Online Boutique v0.10.7 and Chaos Mesh 2.8.8. The local replay benchmark used an Apple M1 with eight cores and 8 GiB RAM. Image digests and the native tracing builds are recorded under `configs/`. [Environment record](docs/CCT-01_HOST_SETUP.md) · [Deployment](docs/CCT-02_LOCAL_DEPLOYMENT.md) · [Tracing build](docs/CCT-03_TRACING_ROLLOUT.md)

## Installation and reproduction

The following commands are instructions for a reader reproducing the submission. They were not executed for the December 1 documentation revision.

### Inspect the saved real experiment

```sh
git clone --branch technical-completion-2026-11-29 https://github.com/maitreya-v/cloud-chaos-twin.git
cd cloud-chaos-twin
git rev-parse HEAD
python3 -m analytics.saved_run
```

The source revision should be `2d812bb970c0df3417fdd900a5e489374033d041`. Open `outputs/cct11-demo/index.html` in a browser. It contains the real service graph, fault timeline, independent labels and recovery. The input label matrix is checksum-bound to its original campaign. The tracked copy is `docs/demo/index.html`. [Saved-run procedure](docs/CCT-11_SAVED_RUN.md)

### Reproduce the graph ablation and forecast audit

```sh
python3 -m observability.fixture
python3 scripts/audit_30s.py --output outputs/forecast-audit
```

The fixture distinguishes direct-parent and ancestry-based link recovery. The audit writes the published comparison populations and score evidence. Complete raw-capture reconstruction uses the original private verification packet and the dedicated verifier instructions. [Forecast audit](docs/CCT-10_FORECAST_AUDIT.md) · [Verification packet](docs/TECHNICAL_COMPLETION.md)

### Install the data-processing environment

```sh
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r ingestion/requirements.txt -r processing/requirements-verify.txt
docker compose -p cct-reproduction -f ingestion/compose.pilot.yaml up -d --wait
python -m processing.benchmark outputs/pipeline/scale-new --bootstrap localhost:19092 --scales 1 10 100
docker compose -p cct-reproduction -f ingestion/compose.pilot.yaml stop
```

Use Java 17 and a fresh Compose project/output directory. Inspect `benchmark.json`, per-scale receipts, physical table counts and restart consistency. Timings depend on hardware and startup. Recorded-telemetry processing additionally needs the approved source archive. [Ingestion instructions](ingestion/README.md) · [Recorded fault replay](docs/CCT-10_PIPELINE_REPLAY.md)

### Prepare a live deployment

Follow the pinned [host setup](docs/CCT-01_HOST_SETUP.md), [Boutique deployment](docs/CCT-02_LOCAL_DEPLOYMENT.md), [tracing rollout](docs/CCT-03_TRACING_ROLLOUT.md) and [private access](docs/PRIVATE_ACCESS.md) guides. Application changes use the deployment owner's identity. Each experiment needs a unique run ID, declared scope, recovery gate and retained receipt. Private kubeconfigs and credentials stay outside Git.

### Rebuild the final report

From the documentation revision containing this README, install ReportLab and build only the document.

```sh
python3 -m pip install reportlab==4.4.9
python3 docs/submission/build_final_report.py
```

The editable source is `docs/submission/report.md`. This produces the final report PDF using the recorded tables and report text.

## Verification and ownership

| Owner | Implementation responsibility | Verification evidence |
| --- | --- | --- |
| Maitreya Vaghulade | Testbed, workload, deployment, private access and integration | Pinned images, baseline, shopping checks and exact restoration |
| Merul Shah | Traces, metrics, selected logs and telemetry verification | Journey matching, independent coverage, health labels and recorded demo |
| Param Shah | Kafka ingestion, Spark normalization and Parquet | Broker offsets, deduplication, table counts, scale and rebuild receipts |
| Komalika Acharya | Scoped chaos, experiment timing and recovery | Observed fault state, effect/recovery and cleanup evidence |
| Mithil Bavishi, with Merul | Service graphs, calibrated health and forecasts | Whole-run splits, cutoff-aware features, independent outcomes and method comparisons |

The archived platform verification records 136 passing unit tests and the recorded runtime checks. The current documentation relies on those preserved receipts. A reader can inspect the ownership history, exact sources, file hashes and scope of each check. [Verification receipt](docs/evidence/CCT-technical-completion-20261129.json) · [Task history](docs/TEAM_TASKS.md)

## Scope and future work

The completed platform covers request-linked telemetry, graph reconstruction, recorded and bounded live processing, repeatable network delay/loss, recovery and independent forecast evaluation. Forecast accuracy is low in the recorded comparisons. The deployment is local, and the scale points characterize local replay. Full raw reproduction requires the private captures in addition to the public receipts.

Validation of pod-failure, CPU, Redis-disruption and traffic-stress experiments, automatic metric selection, broader root/blast-radius evaluation and further validation of the timing extension remain unfinished. These are explicitly bounded future work. The completed experimental workflow supplies the data contracts, measurement gates and reproducible comparisons for that work. [Project plan](docs/PROJECT_PLAN.md) · [Final report](docs/submission/Cloud-Chaos-Twin-Report.pdf)
