# Cloud Chaos Twin

**AMS 560.01 / CSE 542.01 · Group 1 · Stony Brook University · Fall 2026**

Maitreya Vaghulade, Merul Shah, Param Shah, Komalika Acharya and Mithil Bavishi · November 28, 2026

**Code and reproduction:** [https://github.com/maitreya-v/cloud-chaos-twin](https://github.com/maitreya-v/cloud-chaos-twin)

**Submission snapshot:** [submission-2026-11-28-v2](https://github.com/maitreya-v/cloud-chaos-twin/tree/submission-2026-11-28-v2)

## Abstract

Can a service trace explain a slow checkout and give warning before another service becomes affected? We instrumented Online Boutique, verified all 15 expected relationships across three shopping journeys, and recorded bounded delay and recovery on two service targets. In one catalog trial, median caller latency moved from 0.274 to 106.930 to 0.282 ms. Two channels agreed on all 1,548 scorable health windows in the original campaign. A frozen near-limit rule later warned of one frontend impact 26.318 seconds in advance. Its micro F1 was 0.1053 on that held-out test and 0.0 on the companion test. All five baselines scored 0.0 in both. The evidence supports request reconstruction and one prospective match; reliable prediction across runs remains open.

## Introduction and contributions

When a payment RPC slows down, both checkout and the storefront can accumulate latency. A request timer measures what the shopper experienced. Diagnosing the cause requires evidence about which services called one another and when their behavior changed. A forecast has a further requirement. It must reach the operator before the service it names becomes affected.

We contribute a trace verifier that preserves caller ancestry, a dataset with independently checked five-second health windows, and a saved-run demonstration linking the fault and its recovery to measured RPC latency. We compare graph and temporal forecasting baselines on information available at the original cutoff. Recording when a warning was emitted lets us measure advance notice independently of how well two channels agree after the fact.

---

# Tracing and early warning

## Background and related work

Dapper established distributed tracing as a way to follow individual requests through large services [3]. W3C Trace Context specifies how a request carries a trace identifier and parent relationship [4]. We use both properties to associate a controlled shopping request with its distributed trace. They cannot establish the health of a service that never emitted a span.

MicroRCA uses observed relationships to localize performance problems in microservices [5]. Seer uses patterns in tracing data to anticipate quality-of-service violations [6]. These systems motivate distinguishing retrospective localization from prospective warning. A shared benchmark would be needed for a quantitative comparison. The contribution here is the combination of request-linked measurements, explicit coverage checks and a reproducible evaluation protocol for one pinned Boutique deployment.

## Problem formulation and objectives

Define a directed graph with an edge from A to B when A calls B. Delay originating in B can propagate toward A. The experiment manifest identifies the intervention and its verified effective interval. That intervention supplies a root label. Independently defined health observations supply affected-service labels. Observability alone rarely establishes the exact internal causal path.

At cutoff t, a predictor receives only observations whose event and availability times are both at or before t. Its proposed outputs are a ranked list of possible roots and a set of services healthy at t that first become affected within a horizon H. Record the actual emission time to determine whether any useful warning remained. Exclude services with insufficient observations from the relevant denominator and report their number.

---

# From requests to a service graph

## System architecture and design rationale

| Stage | Execution path and rationale |
| --- | --- |
| Shopping workload | A fresh cookie jar isolates a synthetic shopper. Distinct W3C trace IDs identify each HTTP request. The verifier selects browse, add to cart, and checkout. |
| Distributed traces | Boutique sends OTLP to the Collector. Full trace data goes to Jaeger. A private ClusterIP and bounded in-memory backend fit a short experiment [7, 8]. |
| Service metrics | A second trace pipeline selects SERVER spans. The span-metrics connector computes call counts and duration histograms. Prometheus scrapes service and Collector metrics every five seconds [9]. |
| Selected logs and pod state | A Kubernetes reader uses the caller’s project permissions. It captures allowlisted frontend/checkout events and explicit pod readiness/restart gauges. It preserves event and observation times. |
| Analysis handoff | Optional Kafka exporters encode nested OTLP JSON. Param owns ingestion and Spark/Parquet replay. Mithil receives connected service edges. Komalika owns independent fault timing and recovery. |

## Algorithms and methods

**Reconstructing an RPC edge.** Suppose a frontend SERVER span f starts a CLIENT span c before it calls checkout. The checkout SERVER span s identifies c as its parent. Filtering out client spans before joining leaves s disconnected. Our verifier indexes all spans within the exact trace and follows CHILD_OF references to find the nearest server ancestor. It counts the call from frontend to checkout once. Resolved ancestors are cached, making traversal linear in spans and parent references before output sorting.

The verifier rejects cycles, contradictory duplicates and cross-trace parents. It checks reachability from a single frontend SERVER span and allows the known external parent supplied by the probe. A client call without a matching downstream SERVER span leaves the journey edge unverified. The declared whitelist covers specific journey paths. It does not cover every optional Boutique feature.

---

# Health labels and implementation

## Five-second health rules

Thresholds were fitted on a separate healthy run with 59 qualifying windows for each of ten services. Each channel uses twice its own median training-window p95. An unready pod or a positive restart delta is a hard failure. A latency breach or an error fraction of at least 5% requires persistence across two windows. Incomplete observations, low traffic and an unconfirmed first breach can produce an unknown label. The prospective evaluator retains actual first availability and decision-emission times.

## Source walkthrough

| Source | Execution path |
| --- | --- |
| observability/probe.py and lineage.py | Match each shopping request to its exact trace and walk span parents to obtain verified service pairs. |
| observability/coverage.py and live_windows.py | Reconcile native spans with independent proxy observations and counters. Publish a frame only when the evidence closes before the deadline. |
| ingestion/ and processing/ | Replay recorded OTLP and experiment metadata through Kafka. Spark normalizes events, builds windows and writes Parquet with preserved observation times. |
| analytics/health.py, forecast.py and evaluate.py | Fit thresholds on training only, rank eligible services at cutoff and score against a separate outcome channel. |
| analytics/saved_run.py | Join the published same-run journey checks, controller times, latency phases, health summaries and forecast scores into an offline demo. |

**Ownership.** Maitreya owns the testbed and deployment. Merul owns tracing, metrics, selected logs and telemetry verification. Param owns Kafka/Spark processing, Komalika owns controlled faults and recovery, and Mithil owns graph analysis and prediction. Merul and Mithil share responsibility for the health rules and forecast review.

---

# Experiment and reproduction

**Archived baseline.** Maitreya ran Online Boutique v0.10.7 on an Apple M5 host with 16 GiB, using a native linux/arm64 kind cluster with Kubernetes 1.36.4. Ten application microservices and Redis ran in the application namespace. The continuous load generator was disabled. A temporary workload pod ran five closed-loop users with seed 42, upstream weighted shopping tasks, a 120-second warm-up and a nominal 900-second measurement. Latency was measured inside the cluster [1].

The coverage campaign used twelve workers, seed 42 and five browse/cart/checkout journeys per second. Each five-second interval starts 25 journeys over 2.8 seconds and drains. Healthy measurement lasted 300 seconds after a 120-second warm-up. Each fault run had 120 seconds of healthy measurement, a 30-second delay with 10 ms jitter and at least 120 seconds after confirmed recovery. The untraced Envoy 1.40.2 channel supplied independent request counts, timings and outcomes. Versions for the application, observer and fault controller are pinned under configs/.

One healthy run trained the rules. One validation run and two original test runs used the same bounded catalog delay. The supplementary outcome rule was fixed before the final test. The first two fault runs were exploratory for that rule. The single tracing-cost pair uses five closed-loop users and retains the monitoring stack and instrumented binaries.

**Reproduction.** Clone [the project repository](https://github.com/maitreya-v/cloud-chaos-twin) at the corrected submission snapshot below and record its commit. The original campaign inputs remain frozen at 6499bd8cee286c6b485418a4f8091de2919de470 [10]. The demo needs Python 3.9+. The Parquet audit uses PyArrow and the versioned healthy pipeline replay.

```sh
git clone --branch submission-2026-11-28-v2 https://github.com/maitreya-v/cloud-chaos-twin.git
cd cloud-chaos-twin
git rev-parse HEAD
python3 -m cct check
python3 -m unittest discover -s tests
python3 -m analytics.saved_run
python3 -m observability.fixture
python3 scripts/audit_30s.py --output outputs/forecast-audit
python3 -m pip install -r processing/requirements-verify.txt
python3 -m observability.review_recorded
```

The saved-run command rebuilds the final trial shown on the next page. The fixture command reproduces the graph ablation. The replay audit recomputes the paired overhead values and compares the healthy source records with Parquet. All 210 handoff artifact hashes were verified on the shared PC. The exact 53-by-10 independent health-label matrix is published in docs/demo-detail; the CCT-11 guide explains its reproduction.

---

# Measured results

## Effect and recovery

| Catalog-delay trial | Healthy | Delay active | Recovered |
| --- | --- | --- | --- |
| Reserved validation | 0.263 | 104.243 | 0.263 |
| First test | 0.268 | 106.002 | 0.261 |
| Final test | 0.274 | 106.930 | 0.282 |

Table 1. Median caller RPC latency in milliseconds. Only calls wholly within each phase contribute. The final test includes 5,415, 1,350 and 5,400 calls in the three phases. Across healthy training and all three trials, the independent ledger reconciled 265,212 SERVER calls including warm-up. All 2,190 measured service-windows passed coverage checks [10].

A separate shipping-service trial passed its fault/recovery gate: median caller RPC latency 0.2115 → 108.8 → 0.217 ms; all 15 admission checks passed and the temporary policy was restored [14].

## Health labels and warnings

Across the three reserved trials, native and independent rules agreed on 46 affected and 1,502 healthy service-windows. An additional 52 were unknown or censored. In the final supplementary test, each of five forecasting methods scored 0.0 mean F1 at 30 seconds with 86.7% mean scorable coverage. Of 53 decisions, 42 had empty predictions and outcomes under the no-additional baseline. The other 11 had a scorable new impact. The original conservative scoring policy censored pending first breaches and gave undefined F1 for this baseline [10].

Three earlier held-out tests (shared-PC catalog, owner catalog and shipping) returned zero correct warnings for all six methods. The candidate added 3, 1 and 6 false-positive service/cutoff pairs respectively. The owner catalog and shipping trials both passed coverage, effect and recovery. An interrupted shared-PC warm-up and an incomplete replacement capture are recorded separately [13, 15]. The next page gives the new replication.

## Tracing cost and graph ablation

In one matched pair, runtime tracing increased p95 from 21 to 32 ms (+52.38%). Throughput changed by +0.40%, mean VM CPU by +19.53%, and peak VM working set by +4.98%. Both runs had zero failed requests [11]. In the three synthetic journey fixtures, a direct SERVER-parent join recovered 0 of 15 expected links. Following all span parents recovered 15. The separate three live journey examples also verified 4 browse, 2 cart and 9 checkout relationships.

---

# One warning before frontend impact

## Frozen comparison against five baselines

The replication used the same ten-service roster, training-only thresholds, 0.8 near-limit rule and 30-second horizon. Under observed-pending-v2, a service must be healthy at cutoff with scorable independent outcomes. A fully observed first breach can await confirmation. All six methods used the same eligible and scorable populations within each cutoff. At 24 worker slots and five scheduled journeys per second, all three reserved captures passed coverage, effect, recovery and restoration [16].

| Partition / suffix | Near-limit TP / FP / FN | Near-limit micro F1 | Scorable / eligible |
| --- | --- | --- | --- |
| Validation / k-01 | 0 / 1 / 15 | 0.000000 | 452 / 512 |
| Test / k-01 | 0 / 1 / 15 | 0.000000 | 449 / 511 |
| Test / k-02 | 1 / 3 / 14 | 0.105263 | 440 / 490 |

Table 2. Counts are service/cutoff pairs; overlapping horizons can count the same onset. Each of the five baselines had 0 / 0 / 15 in each row. These comprised no additional impact, reverse one-hop, reverse reachability, distance-weighted and temporal risk. The candidate’s mean cutoff F1 on the second test was 0.071429. Micro F1 pools counts within a run. Validation and the two held-out tests remain separate.

## What triggered the warning?

In test k-02, frontend served 75 requests in one complete five-second window, with zero errors and p95 of 37.551 ms. Its healthy-training latency limit was 44.886 ms. The ratio of 0.837 crossed the frozen 0.8 warning threshold while the service was still eligible. The independent channel confirmed onset 26.318 s after emission. The warning preceded the fault request by 16.621 s. Its temporal match earns forecast credit; these data cannot attribute the earlier signal to the later injection [16].

**Reproduction.** Table 2 comes from campaign cct-validation-forecast-rerun-20261128-01. With the private packet, run the command below and compare the JSON with docs/evidence/CCT-10-submission-reproduction.json [17]. The checker hashes every listed file and rebuilds all six methods from saved predictions and independent service windows. The published run summaries and source hashes can be inspected directly without the packet.

```sh
python3 scripts/verify_forecast_packet.py /path/to/replication-audit.zip
```

---

# Limits and next experiments

## Interpretation and threats to validity

The measurements cover a single Boutique deployment on one ARM64 host, two service targets and one failure mechanism. The original three repetitions delayed outgoing catalog traffic. Recorded caller latency and the controller confirm effect and recovery; they do not identify the exact causal path of every health label. Native service spans and the independent proxy time different boundaries. Both use the same persistence rule, which limits what retrospective agreement can establish.

Seven final-run frame ends had a retry or miss because requests were in flight; six fell within the observed delay. A retry can later succeed. Aggregate counts cannot attribute individual forecast errors. Overlapping horizons may count the same onset repeatedly. One independent-reference control alarm occurred before the last injection. Short controls cannot estimate a long-run false-alarm rate.

The off/on pair is sequential and has no replication. Recorded fault replay passed with 3,683 Kafka messages, 11 Parquet tables and identical logical hashes on rebuild [12]. Two subsequent live pod-gauge runs each reconciled 330 Kafka messages and 660 Parquet measurements, with no duplicates after a clean checkpoint restart. Observation-to-Parquet median/p95 was 1.992/5.431 seconds and 1.288/4.020 seconds, including startup batches. Each sampled eleven components thirty times over about a minute. This measures local Kafka/Spark processing of remotely read gauges; application trace/log streaming and forecast-feature latency remain unmeasured. Receipts and commands are in docs/CCT-06_LIVE_INGESTION.md.

## Conclusion and next test

The recorded graph and timeline connect a known intervention to caller latency and recovery. In the final saved catalog trial, the independent rule marked frontend, checkout and recommendation affected during the run. Catalog itself had 52 healthy windows and one unknown. Service-local labels and caller timings answer different operational questions. In the fresh replication, one prospective warning matched independent frontend impact. Repeating with another failure mechanism, longer healthy controls and continuously published application features would test whether that lead recurs and at what false-alarm cost.

---

# References

1. [Group 1. CCT-02 measured baseline and testbed evidence](https://github.com/maitreya-v/cloud-chaos-twin/blob/df96c8c821fbc10dcbaad0ef518eb2b74334f664/docs/evidence/CCT-02-maitreya.json).

2. [Group 1. Frozen Cloud Chaos Twin telemetry implementation, tests and runbook](https://github.com/maitreya-v/cloud-chaos-twin/tree/cfab3d0ce1af576aaa3bbba72276322c8c361c66).

3. [Sigelman et al. *Dapper, a Large-Scale Distributed Systems Tracing Infrastructure*. Google, 2010](https://research.google/pubs/dapper-a-large-scale-distributed-systems-tracing-infrastructure/).

4. [W3C. *Trace Context*. Recommendation, 2021](https://www.w3.org/TR/trace-context/).

5. [Wu et al. *MicroRCA: Root Cause Localization of Performance Issues in Microservices*. NOMS, 2020](https://ieeexplore.ieee.org/document/9110353/).

6. [Gan et al. *Seer: Leveraging Big Data to Navigate the Complexity of Performance Debugging in Cloud Microservices*. ASPLOS, 2019](https://www.csl.cornell.edu/~delimitrou/papers/2019.asplos.seer.pdf).

7. [OpenTelemetry Protocol specification](https://opentelemetry.io/docs/specs/otlp/).

8. [Jaeger 1.76 deployment and storage](https://www.jaegertracing.io/docs/1.76/deployment/).

9. [Prometheus HTTP API](https://prometheus.io/docs/prometheus/latest/querying/api/).

10. [Group 1. Fixed campaign receipt, independent coverage, held-out evaluations and artifact hashes](https://github.com/maitreya-v/cloud-chaos-twin/blob/6499bd8cee286c6b485418a4f8091de2919de470/docs/evidence/CCT-10-validation-20261128.json).

11. [Group 1. Matched tracing overhead, measured summaries and limitations](https://github.com/maitreya-v/cloud-chaos-twin/blob/6499bd8cee286c6b485418a4f8091de2919de470/docs/CCT-04_PAIRED_OVERHEAD.md).

12. [Group 1. Recorded Kafka/Spark fault replay, rebuild checks and versions](https://github.com/maitreya-v/cloud-chaos-twin/blob/6499bd8cee286c6b485418a4f8091de2919de470/docs/CCT-10_PIPELINE_REPLAY.md).

13. [Group 1. Fresh near-limit comparison and excluded retry receipts](https://github.com/maitreya-v/cloud-chaos-twin/blob/d25aa095f10e318d25c85413cd9fa32d16f6d3ee/docs/CCT-10_VALIDATION.md#remote-collector-retry-november-28).

14. [Group 1. Shipping-service fault and restoration receipt](https://github.com/maitreya-v/cloud-chaos-twin/blob/d25aa095f10e318d25c85413cd9fa32d16f6d3ee/docs/evidence/CCT-07-shipping-trial-20261128.json).


15. [Group 1. Catalog and shipping near-limit comparison, validation and held-out tests](https://github.com/maitreya-v/cloud-chaos-twin/blob/d25aa095f10e318d25c85413cd9fa32d16f6d3ee/docs/CCT-10_FRESH_COMPARISON.md).

16. [Group 1. Unchanged-rule forecast replication, complete run scores and file hashes](https://github.com/maitreya-v/cloud-chaos-twin/blob/a53d3c8/docs/CCT-10_FORECAST_REPLICATION.md).

17. [Group 1. Independent submission reproduction of the replication packet](https://github.com/maitreya-v/cloud-chaos-twin/blob/submission-2026-11-28/docs/evidence/CCT-10-submission-reproduction.json).
