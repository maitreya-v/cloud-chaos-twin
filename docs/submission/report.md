# Cloud Chaos Twin

## Controlled experiments for temporal failure propagation in cloud microservices

**AMS 560.01 / CSE 542.01 - Group 1 - Stony Brook University - Fall 2026**

Maitreya Vaghulade, Merul Shah, Param Shah, Komalika Acharya and Mithil Bavishi

Final documentation revision, December 1, 2026

**Repository and source code** [github.com/maitreya-v/cloud-chaos-twin](https://github.com/maitreya-v/cloud-chaos-twin)

**Frozen platform** [technical-completion-2026-11-29](https://github.com/maitreya-v/cloud-chaos-twin/tree/technical-completion-2026-11-29), commit `2d812bb970c0df3417fdd900a5e489374033d041`. This report aligns with the three-slide deck uploaded at `711e41b09192c388bf67bfc66474ab575fdfa8ba`. The separate timing extension retains its own revision and receipts.

## Abstract

Cloud Chaos Twin provides a reproducible platform for studying the temporal effects of microservice faults. It combines an instrumented Kubernetes deployment of Online Boutique, scoped chaos, Kafka/Spark telemetry processing, service-dependency analytics and independent health observations. The team verified all 15 expected journey relationships, reproduced eleven analytical Parquet tables and measured catalog caller median latency of 0.274 ms before a 100 ms network delay, 106.930 ms during it and 0.282 ms after recovery. A bounded live capture reconciled 10,071 normalized records. Local synthetic replay processed 1.59 to 139.45 Kafka messages per replay second across three input sizes. Native and independent health rules agreed on all 1,548 scorable service-windows. Six methods were evaluated against independently observed 30-second outcomes. The strongest primary near-limit test scored micro F1 0.105263, with low accuracy across the recorded comparisons. The contribution is an auditable connection between controlled intervention, reliable reconstruction, data processing and temporal evaluation.

## 1. Introduction

A checkout request traverses several services. A slow storefront response may originate in a downstream dependency, while a service-local timer can miss time spent waiting on the network. Operators need evidence about the disruption's origin, affected services and possible future impact. A controlled experiment supplies a bounded intervention and recovery record. Request-linked telemetry supplies the observations needed to examine those effects. Cloud Chaos Twin joins these into an inspectable experiment, with actual observation and warning times preserved.

The final evidence index links the presentation claims to the recorded experiment sources and their SHA-256 hashes. Frozen source revisions preserve the implementation behind each measured result. [8, 18]

---

# Research gap and contributions

## 1.1 Research gap

Distributed tracing, anomaly detection, root localization and forecasting are established research areas. Our project addresses a concrete experimental gap for the chosen testbed. A reader should be able to connect a known intervention to verified calls, independently observed service impact, processed data and a forecast saved before its target interval. The injected origin and effective fault interval supply intervention labels. Separate health observations establish what was actually affected.

## 1.2 Three completed contributions

| Contribution | Implementation and evidence |
| --- | --- |
| Repeatable controlled measurement | Pinned Boutique deployment, request-linked telemetry, independent proxy and counter reconciliation, repeated catalog/shipping delay, and two held-out packet-loss trials with recovery |
| Reproducible data engineering | Four Kafka topics, explicit normalization, finite Spark replay and eleven Parquet tables, local scale measurements, recorded healthy/fault verification and bounded continuous application processing |
| Temporal analytics and evaluation | Ancestry-aware service graph, service-specific health calibration, six primary forecast methods, independent scoring and a saved real-run graph and timeline |

The novelty is the implemented connection between these components and its evidence trail. The workflow preserves the distinction between reconstructing observed calls, classifying service health and evaluating future warnings. Each stage exposes its input identity, time semantics and verification conditions. [8-16]

## 2. Background and related work

Dapper established distributed tracing as a way to follow individual requests through large services. W3C Trace Context standardizes request identifiers and parent propagation. These provide the basis for associating a shopping operation with its trace and walking the observed call path. [1, 2]

DeathStarBench supplies representative microservice benchmark applications and motivates repeatable workload characterization. Online Boutique supplies our concrete shopping testbed. MicroRCA studies performance-problem localization using service relationships, while Seer learns patterns associated with upcoming quality-of-service violations. These works motivate our graph and temporal comparisons. [3-6]

Cloud Chaos Twin evaluates transparent in-project methods against the same independent outcomes within each run. Its reconstruction ablation and measured processing results support the implementation contribution. A quantitative comparison with external localization or prediction systems would require a shared workload, labels and evaluation protocol.

---

# Problem formulation and objectives

## 3. Temporal service impact

Let `G(t) = (V, E(t))` be the service graph available at cutoff `t`. An edge `A -> B` means A calls B. A disruption at B can expose callers upstream in the dependency graph. The calibrated roster contains ten instrumented application services. Redis is an explicit application dependency in the deployment, while the ten-service forecast roster follows the recorded instrumentation and calibration.

For each service, a closed five-second window records request count, errors, p95 latency, readiness, restart change, completeness and availability. The health rule returns `healthy`, `affected` or `unknown`. At cutoff t, only observations whose event/window time and actual availability are no later than t enter the predictor. Already affected services are excluded from the newly affected target.

Let P(t,h) be the predicted set of newly affected services and A(t,h) the independently observed set among eligible, scorable services within horizon h. The primary reserved comparisons use h = 30 seconds. The implementation also accepts 10- and 60-second horizons. Reported primary results retain the declared 30-second protocol.

## 3.1 Evaluation outputs

| Output | Definition and implemented scope |
| --- | --- |
| Dependency reconstruction | Observed caller-to-callee edges and required journey relationships, checked against the declared trace paths |
| Root investigation | Earliest observed anomaly and largest normalized anomaly rankings. Top-1, top-3 and reciprocal rank are implemented per decision |
| New impact | TP = count(P intersect A), FP = count(P minus A), FN = count(A minus P). Micro F1 = 2TP / (2TP + FP + FN) |
| Impact extent | Set Jaccard, affected-count absolute error and affected-fraction absolute error, with the eligible/scorable population recorded |
| Timing and coverage | Signed lead = independently confirmed onset minus actual emission. Eligible and scorable counts, censored services and control alarms accompany the scores |

Unknown observations retain that state. Empty outcome/prediction cases use the scorer's explicit zero-denominator convention. A fully observed first breach can await confirmation under `observed-pending-v2`; this leaves the health rule and cutoff eligibility intact. Overlapping horizons may count one onset at several decision times. [13, 15]

## 3.2 Completion criteria

The completed platform connects healthy shopping, a scoped intervention, measured symptoms, recovery, saved data and a reproducible graph/timeline. Forecasting is assessed by independent future outcomes and actual emission times. This supplies a measurable objective even when a candidate produces few correct warnings.

---

# System architecture and design rationale

## 4. An experimental execution path

The architecture separates collection, processing, prediction and evaluation. The public saved demo works from a fresh checkout without a running cluster.

```architecture
Shopping workload and scoped faults | Boutique on Kubernetes
OpenTelemetry collection | Jaeger, Prometheus and selected logs
Kafka topics and immutable offsets | Spark normalization and Parquet
Service graph and cutoff forecasts | Independent outcomes and saved demo
```

Figure 1. Logical execution path. Native service observations feed analysis. The independent proxy, request counters, pod observations and controller records supply coverage and outcome evidence. Experiment metadata is isolated from predictive features.

| Layer | Design rationale |
| --- | --- |
| Testbed | Docker/kind runs ten application services and Redis with pinned images. Tailscale and Kubernetes roles provide individual team access |
| Observability | OpenTelemetry forwards spans to Jaeger. SERVER span metrics supply counters and histograms for Prometheus. Selected logs and pod gauges preserve event and observation times |
| Data plane | Kafka buffers versioned resource groups. Frozen offset intervals make finite replay repeatable. Spark produces typed, column-oriented Parquet tables |
| Evaluation plane | Untraced Envoy request records, independent counters and pod state support reconciliation. Fault status and recovery are recorded separately |
| Presentation | A portable HTML report joins the saved service graph, fault timing, independent health matrix and forecast evidence |

## 4.1 Execution modes

Primary frozen forecasting campaigns use the verified direct-query path. The bounded live Kafka/Spark capture separately publishes observed service and dependency-edge features with revision and publication times. PR #28 introduces a committed-Parquet timing path and a separate held-out campaign. Its source and results are identified independently of the primary frozen platform. [12, 16, 18]

The experiment runner requires explicit target selection, a bounded duration, healthy initial state, measured effect and recovery, and cleanup. A fault being accepted by Kubernetes is followed by observation of injection and recovery. The retained receipt identifies the actual execution path and the scope of each check.

---

# Data engineering architecture

## 4.2 Kafka, Spark and Parquet

The pipeline accepts nested OTLP resource groups. A single Kafka message can contain several spans, metrics or log records. Four topics separate traces, metrics, selected logs and experiment records. Publishing waits for acknowledgements, and saved starting/ending offsets define the replay interval. Kafka LogAppendTime records actual broker arrival. [7, 11]

Spark reads the declared interval, normalizes resource/scope data, deduplicates signal identities, resolves server lineage and builds epoch-aligned five-second windows. Contradictory duplicate records fail validation. An identical replay returns the committed receipt. A new output directory supports a separate full rebuild.

| Table group | Purpose |
| --- | --- |
| raw_telemetry; raw_experiments | Original envelopes, offsets and separate experiment metadata |
| spans; metrics; logs | Normalized values, identities, units, event/observation times and content hashes |
| lineage | Nearest SERVER ancestry and linked/root/missing-parent diagnostics |
| service_windows; edge_windows | Request/error counts, latency summaries, call direction and availability |
| metric_deltas; metric_windows; log_windows | Gauge/counter semantics, latest series observations and selected event counts |

These groups contain eleven physical analytical tables. The recorded fault replay consumed 3,683 messages and rebuilt the same logical rows across all eleven tables. The dedicated synthetic benchmark checks expected record counts, deliberate duplicate removal and clean restart consistency at three input sizes. [11, 12]

## 4.3 Bounded continuous processing

The live path uses Spark Structured Streaming. Each microbatch collects at most 256 Kafka messages for normalization in the driver, while Spark reads Kafka and writes Parquet. Retained spans allow late parents to revise dependency-edge features. A directory rename publishes each batch, and the receipt records actual post-write time and partition offsets.

Features describe the observed prefix. Completeness remains false until independent coverage and fresh pod evidence establish that a health window is usable. Consumers must consider the batch receipt's persisted time in addition to record-level availability. The captured live path measured first service/edge publication separately from later revisions. A clean checkpoint restart preserved the committed files. [16]

## 4.4 Data quality and timestamps

Normalization validates signal types, finite values, histogram structure and identity consistency. Missing metric points retain missing status. Counter resets and incompatible series retain explicit delta states. Record availability includes rounded event time, source observation and broker arrival. Replay execution time is recorded separately, preserving the distinction between inspecting a historical dataset and issuing a warning during its original run.

---

# Algorithms, metrics and service health

## 5. Reconstructing service dependencies

A callee SERVER span can identify an upstream CLIENT span as its parent. Joining only SERVER parents loses this relationship. The verifier indexes spans within the same trace, walks CHILD_OF references to the nearest SERVER ancestor, caches ancestry and counts the caller-to-callee edge once. It checks expected journey reachability and rejects cycles, contradictory identities and cross-trace links. The observed graph supplies dependency evidence. [9]

## 5.1 Which metrics does the implementation choose?

| Metric or observation | Implemented purpose and decision |
| --- | --- |
| SERVER p95 latency | Detect slower service execution against a service-specific limit fitted from healthy training |
| Error fraction | Detect unsuccessful calls. An error fraction of at least 5% is a breach |
| Readiness and restart change | Detect availability/process disruption. Unready state or a positive restart delta is sufficient for affected status |
| Request count and coverage | Establish usable latency/error evidence. The calibrated rule requires at least 20 requests per five-second window, complete accounting and fresh pod evidence |
| Call edges, logs and resources | Context for diagnosis, request correlation and experiment headroom/stop conditions |

Each channel fits `L(s) = 2 x median(healthy training-window p95 for service s)`. The measured training run supplied 59 qualifying windows for each of ten services. Latency/error impact requires two consecutive breaches. Readiness/restart hard failures can determine affected status immediately. [13]

## 5.2 Metric selection and observation reliability

Signal selection is explicit in the implementation, and the thresholds come from healthy training data. The code does not learn an unrestricted choice of metrics. It distinguishes data reliability from observed service behavior through normalization, independent request accounting, pod freshness and actual availability. Missing, late or low-volume latency/error evidence yields unknown status. A missing observation is never inserted as a healthy zero.

During a fault, inspect the symptom that caused the health label. Latency explains slowness, errors explain unsuccessful requests, and readiness/restarts explain availability disruption. Caller RPC timing helps reveal waiting outside the callee's own timer. This provides an interpretable metric choice for each symptom. Automatic feature selection remains future work.

---

# Temporal forecasting and false positives

## 5.3 Baselines and early-warning candidate

At each cutoff the algorithm builds the available graph and current service states. Healthy services are eligible to become newly affected. Reverse traversal identifies callers exposed to affected dependencies. The five baselines and near-limit candidate are evaluated on identical cutoffs and independent outcomes within each run. [14, 15]

| Method | Implemented decision rule |
| --- | --- |
| No additional impact | Predict an empty newly affected set |
| Reverse one-hop | Predict healthy immediate callers of affected services |
| Reverse reachability | Predict healthy services reachable upstream from affected dependencies |
| Distance-weighted | Weight shortest reverse paths by observed call share and distance; threshold 0.5 |
| Temporal risk | Adjust the weighted score using anomaly strength and positive latency trend; threshold 0.5 |
| Near-limit | Warn on a currently healthy service at 0.8 of its frozen normalized latency/error limit; main comparison horizon 30 seconds |

## 5.4 Which service should be investigated?

The implementation ranks currently affected services by earliest observed anomaly and largest normalized anomaly. The graph provides the dependency context, while selected logs and pod observations supply supporting detail. These are investigation rankings. An injected origin recorded by the fault manifest is a separate evaluation label. Complete phase-specific root-ranking and ordered propagation-path summaries remain unfinished.

## 5.5 How are false positives handled?

Adequate request counts, service-specific calibration, completeness checks and two-window persistence are implemented guards. Prediction evaluation then measures their outcome. A predicted service that remains independently healthy through the 30-second horizon counts as a false positive among scorable services. A newly affected service omitted by the predictor counts as a miss. Unknown outcomes are censored and reported with coverage.

Retrospective health agreement and prospective warning accuracy have different denominators. The observed 1,548/1,548 health agreement therefore does not establish error-free forecasting. Table 5 reports false predictions and missed impacts explicitly. Actual emission time determines signed warning lead. [13, 15]

## 5.6 Time-to-impact extension

The separate timing method in PR #28 fits a robust Theil-Sen latency trend to contiguous, complete windows available at cutoff. It projects threshold crossing and persistence confirmation. The certified-input adapter checks committed native identities, ancestry, availability, coverage and pod evidence. Its two recorded test results and healthy control are reported separately in Table 6. [18]

---

# Implementation and source walkthrough

## 6. Sources, interfaces and ownership

The source tree implements the execution path behind the recorded outputs. The primary platform is frozen at `2d812bb970c0df3417fdd900a5e489374033d041`. The table identifies entry points and their actual responsibilities. [8]

| Source and owner | Execution path and verification |
| --- | --- |
| infra/; workload/ - Maitreya | Pinned deployment, access, shopping workload and integration. Original baseline recorded 1,000 successful requests and 46 checkouts |
| observability/probe.py; lineage.py - Merul | Match shopping trace IDs and traverse ancestry. Verify required browse, cart and checkout relationships |
| coverage.py; reference_control.py; live_windows.py - Merul/Maitreya | Reconcile native/proxy identities and counters, join fresh pod observations, admit timely frames and restore the temporary reference |
| ingestion/kafka_io.py; recorded.py; pilot.py - Param | Publish acknowledged messages, freeze offsets and convert approved measured journey/fault archives |
| processing/normalize.py; replay.py; live.py - Param | Validate signal semantics, deduplicate, derive lineage/windows and write typed Parquet. Live microbatches retain late-parent context |
| analytics/graph.py; health.py; forecast.py - Mithil/Merul | Build observed graphs, fit training-only limits, classify service health, rank anomalies and generate the five baselines plus near-limit candidate |
| analytics/evaluate.py; campaign_compare.py - Mithil/Merul | Score independent outcomes, censor unknowns, retain warning times and set/count/fraction errors, and compare matching populations |
| scripts/validate_cct10.py; packet_loss_trial.py - Komalika/integration | Reserve trials and retain observed fault state, effect, recovery and cleanup receipts |
| analytics/saved_run.py - entire team | Render versioned same-run graph, fault timeline, health matrix, phase latency and forecast evidence into portable HTML |

## 6.1 Verification and source boundaries

The archived platform verification records 136 passing unit tests, runtime receipts, physical Parquet checks, file hashes and exact restoration. Those records retain their original revisions. Maitreya owns testbed/integration, Merul telemetry, Param processing, Komalika controlled faults, and Mithil graphs/forecasts with Merul's health review. Integrated evidence includes owner-assisted execution. [16]

The slide upload is `711e41b09192c388bf67bfc66474ab575fdfa8ba`. The separate timing extension is `cbf214797ef9c22399e1634afdbcaafe0edea9e1`, PR #28. Public receipts and selected labels are in GitHub. Full original captures require the private verification packets. The documentation index links claims to these sources and hashes. [18]

---

# Experimental setup

## 7. Workloads, datasets and parameters

| Environment | Recorded configuration |
| --- | --- |
| Shared deployment | Apple M5 ARM64, 16 GiB RAM; Docker/kind; Kubernetes 1.36.4; Online Boutique v0.10.7; ten services and Redis; Chaos Mesh 2.8.8 |
| Monitoring/reference | OpenTelemetry Collector, Jaeger 1.76, five-second Prometheus scrapes and pinned Envoy 1.40.2 reference image |
| Local scale benchmark | Apple M1, eight cores, 8 GiB RAM; Spark 4.0.1 local[2], Kafka 3.9.1, kafka-python 2.2.15 and Java 17+ |
| Saved analysis/audit | Python 3.9+ for standard-library analysis; PyArrow 21.0.0 for physical Parquet inspection |

| Dataset or campaign | Workload and measurement procedure |
| --- | --- |
| Initial baseline and tracing cost | Five closed-loop users, seed 42, 120 s warm-up and 900 s nominal measurement. Paired tracing off/on uses the same instrumented images |
| Recorded healthy and synthetic scale | Measured journeys contain 36 SERVER spans, 42 metric points and 14 selected logs. Scale uses 1/10/100 synthetic fixtures plus one deliberate duplicate fixture at each size |
| Health calibration and delay trials | Seed 42; five scheduled journeys/s; 120 s warm-up; 300 s healthy training. Fault trials have 120 s baseline, 100 ms delay with 10 ms jitter for 30 s, and at least 120 s recovery |
| Replication and packet loss | Delay replication uses 24 worker slots. Loss uses 32 slots with the same offered arrival rate, 10% outgoing catalog loss for 30 s and frozen thresholds/scoring |
| Bounded live processing | Two-minute low-rate shopping probe and a dedicated private broker; 29 nonempty commits, including 24 while shopping is active |

Whole-run splits prevent overlap between calibration, validation and reserved tests. The near-limit threshold is 0.8, the main horizon is 30 seconds and scoring is `observed-pending-v2`. Fault metadata is withheld from predictors. Unknown/insufficient windows retain their status. [10-16]

For packet loss, every phase requires at least 20 fully contained caller RPCs. Active p95 must reach max(2 x baseline, baseline + 50 ms). Recovered p95 must be at most max(3 x baseline, baseline + 10 ms). Both accepted trials passed the predeclared effect, recovery, coverage and restoration gates. The separate timing campaign retains its own frozen plan and run identities. [16, 18]

---

# Reproduction procedure

## 7.1 Saved real-run demonstration

The public demo needs Git and Python 3.9+. From a new checkout, the following commands recreate the saved real experiment at the primary frozen source. They use the same versioned public inputs as the archived saved demonstration.

```sh
git clone --branch technical-completion-2026-11-29 https://github.com/maitreya-v/cloud-chaos-twin.git
cd cloud-chaos-twin
git rev-parse HEAD
python3 -m analytics.saved_run
python3 -m observability.fixture
python3 scripts/audit_30s.py --output outputs/forecast-audit
```

The expected source is `2d812bb970c0df3417fdd900a5e489374033d041`. Open `outputs/cct11-demo/index.html`. The tracked `docs/demo/summary.json` supplies Table 1's saved catalog phases. The fixture output supplies Table 2's reconstruction ablation. Public campaign receipts supply Table 5's score populations and counts.

## 7.2 Local processing reproduction

Use Python 3.11/3.12, Java 17, Docker Compose and a new project/output directory. Dependency files pin the measured Spark/Kafka client and Parquet-audit packages.

```sh
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r ingestion/requirements.txt -r processing/requirements-verify.txt
docker compose -p cct-reproduction -f ingestion/compose.pilot.yaml up -d --wait
python -m processing.benchmark outputs/pipeline/scale-new --bootstrap localhost:19092 --scales 1 10 100
docker compose -p cct-reproduction -f ingestion/compose.pilot.yaml stop
```

`benchmark.json` and per-scale receipts supply Table 3. Timing varies with the environment. Compare counts, duplicate handling, declared offsets and restart consistency. The recorded-telemetry adapters additionally require the approved original source archive.

## 7.3 Evidence-to-result mapping

| Report result | Source and reproduction route |
| --- | --- |
| Fault/recovery and health, Table 1 | Saved demo and original coverage/label receipts [13] |
| Replay and live processing, Tables 3-4 | Benchmark JSON, fault-replay receipt, physical live verification and pipeline runbooks [11, 12, 16] |
| Graph ablation, Table 2 | observability.fixture and recorded live journey verification [9] |
| Forecasts, Tables 5-6 | Frozen comparison receipt and separate timing-follow-up receipt with original artifact hashes [15, 16, 18] |

The README provides installation, architecture, execution, frozen revisions, verification and ownership. Full raw audits use the private packets and their dedicated verifier instructions. The report PDF is rebuilt separately with `python3 docs/submission/build_final_report.py` from its editable source.

---

# Results - fault effects and service visibility

## 8.1 Controlled effects and recovery

| Trial and caller-latency metric | Healthy ms | Active ms | Recovered ms |
| --- | --- | --- | --- |
| Catalog validation, median | 0.263 | 104.243 | 0.263 |
| Catalog test 1, median | 0.268 | 106.002 | 0.261 |
| Catalog test 2, median | 0.274 | 106.930 | 0.282 |
| Shipping delay, median | 0.2115 | 108.8 | 0.217 |
| Catalog loss test 1, p95 | 0.772 | 188.298 | 0.677 |
| Catalog loss test 2, p95 | 0.648 | 108.513 | 0.697 |

Table 1. Caller RPC latency for calls wholly within phase bounds. Delay is 100 ms for 30 s. Loss is 10% for 30 s. Each series retains its own quantile and effect gate. [13, 16]

The saved catalog phase plot includes 5,415 healthy, 1,350 active-delay and 5,400 recovery calls, with near-baseline median latency after recovery. The loss trials independently reconciled 65,196 and 64,836 SERVER calls and produced 540 and 530 complete measured service-windows. These recorded outcomes support repeatable intervention and recovery across two network mechanisms.

## 8.2 Independent health observations

Across the original three reserved trials, the native and reference rules agreed on 46 affected and 1,502 healthy service-windows. All 1,548 scorable windows agreed. Another 52 of 1,600 windows remained unknown or censored. [13]

In the saved catalog run, frontend, checkout and recommendation showed affected windows. Catalog itself had 52 healthy windows and one unknown. The independent proxy and service-local SERVER span time different boundaries. A network delay can increase caller waiting while leaving much of the callee's own measured execution close to baseline. This directly informs which metric to inspect during diagnosis.

## 8.3 Dependency reconstruction

| Method or observed journey | Required relationships recovered |
| --- | --- |
| Direct SERVER-parent matching, constructed fixture | 0 / 15 |
| Walk span ancestry, same fixture | 15 / 15 |
| Live browse; cart; checkout checks | 4 / 4; 2 / 2; 9 / 9 |

Table 2. Ancestry restores the fixture's 15 expected links. Live checks verify 4/2/9 journey relationships on a graph with ten services and thirteen distinct edges. Journey counts include repeated edges. [9, 14]

---

# Results - processing and overhead

## 8.4 Synthetic replay scale

| Metric | 1 fixture | 10 fixtures | 100 fixtures |
| --- | --- | --- | --- |
| Kafka messages, including duplicate fixture | 22 | 121 | 1,111 |
| Unique spans / metrics / logs | 19 / 2 / 1 | 190 / 20 / 10 | 1,900 / 200 / 100 |
| Producer time, seconds | 0.363 | 0.563 | 1.924 |
| Replay time, seconds | 13.844 | 7.832 | 7.967 |
| Messages per replay second | 1.589 | 15.449 | 139.446 |
| Parquet bytes | 71,759 | 125,959 | 429,740 |
| Duplicate and restart checks | Pass | Pass | Pass |

Table 3. Saved synthetic replay on Spark local[2]. Rates exclude producer time. The slide rounds them to 1.59, 15.45 and 139.45, an approximately 87.8x change across batch sizes. These local measurements include startup effects. [11]

Recorded healthy replay consumed 33 messages and produced 36 spans, 42 metric points and 14 logs in 15.131 s. Recorded fault replay consumed 3,683 messages and produced 6,492 spans, 1,006 metrics and 495 logs. All eleven fault-replay tables reproduced the same logical row hashes on full rebuild. [11, 12]

## 8.5 Bounded live application processing

| Signal or feature | Recorded rows/windows | Event/publication delay p95 |
| --- | --- | --- |
| Traces | 8,355 | 13.297 s from event to Parquet |
| Metrics | 772 | 9.331 s from event to Parquet |
| Selected logs | 944 | 20.186 s from event to Parquet |
| Service / edge features | 267 / 325 final windows | 9.567 / 9.621 s after window end, first publication |

Table 4. The November 29 capture reconciled 168 Kafka messages and 10,071 normalized records, with 24 of 29 nonempty commits during active shopping. A checkpoint restart retained committed files. Feature values describe revisable observations. The captured Collector interval can include background activity. [16]

A separate local graph benchmark used invented chains of 10/100/1,000 services. Median construction times were 0.111/0.858/8.785 ms over three repeats. [14]

## 8.6 Collection overhead

One matched five-user tracing off/on pair changed request p95 from 21 to 32 ms, with throughput +0.40%, mean VM CPU +19.53% and peak working set +4.98%. Both phases recorded zero failed requests. One sequential pair supports a descriptive measurement for that workload. [17]

---

# Results - forecasts and false positives

## 8.7 Six-method primary comparison

| Held-out near-limit run | TP / FP / FN | Micro F1 | Scorable / eligible |
| --- | --- | --- | --- |
| Catalog delay 20261128k-01 | 0 / 1 / 15 | 0.000000 | 449 / 511 |
| Catalog delay 20261128k-02 | 1 / 3 / 14 | 0.105263 | 440 / 490 |
| Packet loss 20261129a-01 | 1 / 11 / 21 | 0.058824 | 435 / 504 |
| Packet loss 20261129a-02 | 0 / 1 / 14 | 0.000000 | 441 / 506 |

Table 5. All five baselines scored micro F1 0.0 in these tests. Validation k-01 scored 0.0, and three earlier held-out comparisons also had zero correct warnings. Counts represent service/cutoff pairs, with overlapping forecast horizons. Complete IDs, populations and hashes are in the campaign receipts. [15, 16]

The delay k-02 frontend warning arrived 26.318 s before independent confirmation and 16.621 s before the fault request. The loss a-01 adservice warning arrived 21.296 s before confirmation and 12.081 s before its fault request. Both earn temporal matches under the frozen scorer. Their ordering leaves causal anticipation of the later injection unestablished. Accuracy is low in the recorded comparisons, with explicit false positives and misses.

## 8.8 Separate timing-model follow-up

| Saved run, campaign cct-eta-20261129a | TP / FP / FN | Micro F1 | Scorable / eligible |
| --- | --- | --- | --- |
| cct-probe-eta-20261129a-01 | 1 / 46 / 14 | 0.032258 | 456 / 507 |
| cct-probe-eta-20261129a-02 | 1 / 50 / 14 | 0.030303 | 437 / 501 |
| cct-probe-eta-20261129a-control | 0 / 66 / 0 | 0.000000 | 519 / 564 |

Table 6. Recorded `trend_eta` extension, source `cbf214797ef9c22399e1634afdbcaafe0edea9e1`, PR #28. Counts are tabulated from the stored evaluations. The December 1 evidence receipt supplies run IDs, original prediction/evaluation/independent-label hashes and the accepted campaign/restoration receipt. The two tests and control retain the original frozen horizon, scoring policy and calibration. [18]

The two matched estimates had signed lead times of 5.538 and 21.357 s, with absolute timing errors of 10 and 5 s, respectively. Each error has one matched case. The healthy control's 66 false-positive predictions show the candidate's sensitivity to fluctuations. They count overlapping service/cutoff predictions. The extension remains an experimental candidate and is outside the primary frozen source.

## 8.9 Implications

The platform makes graph recovery, processing consistency, fault effect/recovery and warning quality inspectable within the same workflow. Its recorded comparisons identify where further forecasting improvements should be measured. Health-label agreement, one positive warning and data-processing throughput retain their own meanings and denominators.

---

# Discussion and conclusion

## 9. Limitations and threats to validity

The completed experiments use one local ARM64 Boutique deployment with narrow workloads and two network fault mechanisms. Native and proxy durations time different boundaries, and both health channels use the same persistence rule. Retrospective agreement excludes unknown/censored windows. Missing spans, clock behavior and observation delay can affect validity. Coverage and timing guards preserve these conditions explicitly.

Forecast accuracy is low, with false predictions and missed impacts in the retained tests. Overlapping horizons correlate service/cutoff outcomes. The highlighted primary warnings precede fault requests. Their timing alone cannot establish causal prediction of the injected disruption. The separate timing candidate also has substantial control false positives.

Processing benchmarks use local synthetic data at three sizes and a bounded live capture. They characterize recorded throughput, publication delay and clean restart behavior. Multi-node capacity, maximum sustainable throughput and arbitrary crash recovery remain unvalidated. Some full raw-capture reproductions require private originals.

Unfinished validation includes pod-failure, CPU, Redis dependency disruption and traffic stress. Automatic metric selection, full phase-specific root/path/blast-radius summaries and broader validation of the timing extension remain future work. The 27- and 108-run matrices in the startup plan are proposed study sizes, and are not reported as completed experiments.

## 10. Conclusion and future work

Cloud Chaos Twin delivers a working experimental platform for controlled microservice failures. It reconstructs verified service relationships, processes recorded and bounded live telemetry through Kafka/Spark/Parquet, measures effect and recovery across network delay and loss, and evaluates warnings against independently observed outcomes. The saved real-run view and frozen source let readers inspect how each principal result was obtained.

The project's novelty is the implemented connection between controlled intervention, trustworthy request reconstruction, data engineering and temporal evaluation. Its strongest measured contributions are complete required-journey recovery, consistent replay/physical data checks and independently accounted fault/recovery evidence. The forecast comparisons provide a concrete research result about warning quality on this testbed.

Future work can use the same measurement gates to validate additional failure mechanisms, evaluate longer healthy controls and improve warning precision and recall. Model or metric-selection changes should use development data, be frozen before new held-out experiments, and retain failed attempts and recovery receipts. This preserves the project's central contribution, a reproducible basis for assessing temporal impact.

---

# References and source evidence

[1] Sigelman et al. *Dapper, a Large-Scale Distributed Systems Tracing Infrastructure*. Google, 2010. [Paper](https://research.google/pubs/dapper-a-large-scale-distributed-systems-tracing-infrastructure/)

[2] W3C. *Trace Context*. Recommendation, November 2021. [Specification](https://www.w3.org/TR/trace-context/)

[3] Gan et al. *An Open-Source Benchmark Suite for Microservices and Their Hardware-Software Implications for Cloud and Edge Systems*. ASPLOS, 2019. [Paper](https://people.csail.mit.edu/delimitrou/papers/2019.asplos.microservices.pdf)

[4] GoogleCloudPlatform. *Online Boutique*, source release v0.10.7. [Source](https://github.com/GoogleCloudPlatform/microservices-demo/tree/v0.10.7)

[5] Wu et al. *MicroRCA: Root Cause Localization of Performance Issues in Microservices*. NOMS, 2020. [Author implementation](https://github.com/elastisys/MicroRCA)

[6] Gan et al. *Seer: Leveraging Big Data to Navigate the Complexity of Performance Debugging in Cloud Microservices*. ASPLOS, 2019. [Paper](https://www.csl.cornell.edu/~delimitrou/papers/2019.asplos.seer.pdf)

[7] Apache Spark. *Spark 4.0.1 Kafka integration*. [Documentation](https://spark.apache.org/docs/4.0.1/streaming/structured-streaming-kafka-integration.html)

[8] Group 1. *Frozen Cloud Chaos Twin implementation*. Commit 2d812bb970c0df3417fdd900a5e489374033d041. [Source](https://github.com/maitreya-v/cloud-chaos-twin/tree/technical-completion-2026-11-29)

[9] Group 1. *Trace rollout and expected journey verification*. [Evidence](https://github.com/maitreya-v/cloud-chaos-twin/blob/2d812bb970c0df3417fdd900a5e489374033d041/docs/CCT-03_TRACING_ROLLOUT.md)

[10] Group 1. *Deployment, controlled workload and original baseline*. [Receipt](https://github.com/maitreya-v/cloud-chaos-twin/blob/2d812bb970c0df3417fdd900a5e489374033d041/docs/evidence/CCT-02-maitreya.json)

[11] Group 1. *Kafka/Spark pipeline and local scale benchmark*. [Receipt](https://github.com/maitreya-v/cloud-chaos-twin/blob/2d812bb970c0df3417fdd900a5e489374033d041/docs/evidence/CCT-05-06-benchmark.json)

[12] Group 1. *Recorded fault replay, physical counts and rebuild*. [Runbook](https://github.com/maitreya-v/cloud-chaos-twin/blob/2d812bb970c0df3417fdd900a5e489374033d041/docs/CCT-10_PIPELINE_REPLAY.md)

[13] Group 1. *Independent coverage, healthy calibration and reserved trials*. [Receipt](https://github.com/maitreya-v/cloud-chaos-twin/blob/2d812bb970c0df3417fdd900a5e489374033d041/docs/evidence/CCT-10-validation-20261128.json)

[14] Group 1. *Graph implementation and synthetic chain benchmark*. [Evidence](https://github.com/maitreya-v/cloud-chaos-twin/blob/2d812bb970c0df3417fdd900a5e489374033d041/docs/evidence/CCT-09-10-mithil.json)

[15] Group 1. *Frozen forecast replication, outcomes and file hashes*. [Evidence](https://github.com/maitreya-v/cloud-chaos-twin/blob/2d812bb970c0df3417fdd900a5e489374033d041/docs/CCT-10_FORECAST_REPLICATION.md)

[16] Group 1. *November 29 live pipeline, packet loss and restoration*. [Results](https://github.com/maitreya-v/cloud-chaos-twin/blob/2d812bb970c0df3417fdd900a5e489374033d041/docs/TECHNICAL_COMPLETION.md)

[17] Group 1. *Matched tracing off/on overhead*. [Receipt](https://github.com/maitreya-v/cloud-chaos-twin/blob/2d812bb970c0df3417fdd900a5e489374033d041/docs/evidence/CCT-04-paired-overhead-20261128.json)

[18] Group 1. *December 1 documentation index and saved timing-follow-up hashes*. [Documentation index](https://github.com/maitreya-v/cloud-chaos-twin/blob/739ae58956a726193778846d6fa61e2535e72560/docs/evidence/CCT-final-documentation-20261201.json) · [Timing records](https://github.com/maitreya-v/cloud-chaos-twin/blob/739ae58956a726193778846d6fa61e2535e72560/docs/evidence/CCT-timing-heldout-20261129.json)
