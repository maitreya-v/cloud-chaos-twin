# Team task board

## Current technical follow-up — November 29, 2026

Both previously unmeasured engineering experiments now pass: bounded live application processing/feature publication and two held-out packet-loss trials. The live path independently reconciled 168 Kafka messages and 10,071 normalized records, verified the feature values and passed checkpoint restart. Both packet-loss trials passed independent trace coverage, effect/recovery and exact restoration. All six forecast evaluations reproduced; near-limit micro F1 was 0.058824 and 0.0, while every baseline scored 0.0. Useful repeatable warning remains unproven. Failed attempts remain excluded and recorded. Personal sign-off is not implied.

[Technical acceptance, exact run IDs and reproduction](TECHNICAL_COMPLETION.md) · [Live receipt](evidence/CCT-live-application-pipeline-20261129.json) · [Packet-loss receipt](evidence/CCT-packet-loss-validation-20261129.json)

Earlier milestones below retain their original dates and acceptance scope.

## Submission snapshot

The submission contains a three-slide presentation with timed notes, the technical report, and the offline demo. Merul independently verified every checksum in the November 28 replication packet and rebuilt the six-method evaluation for validation and both held-out tests. The measured frontend lead was 26.318 seconds in test k-02. At that snapshot a second failure mechanism and continuous application trace/log and feature latency remained unmeasured; their later validation is linked above. Repeatable useful warning remains unproven. Dated entries below describe the state at each milestone. [Submission files](submission/) · [Reproduction receipt](evidence/CCT-10-submission-reproduction.json)

## Forecast comparison audit and owner replication - November 28, 2026

- Rebuilt four archived valid evaluations from saved predictions and independent
  windows; the prior F1 1.0 was retrospective label agreement, not a forecast.
- Froze unchanged source `a3f1acd` and completed validation plus two held-out
  catalog trials: all 16,251 HTTP operations succeeded, all 195,012 SERVER calls
  reconciled and all 1,590 measured service-windows passed independent coverage.
- Validation and the first test had F1 0.0. The second near-limit test had
  TP/FP/FN 1/3/14, mean cutoff F1 0.071429, micro F1 0.105263 and one
  26.318-second frontend warning. The five baselines stayed at 0.0. Both tests
  remain reported; no rule was selected or tuned on their outcomes.
- Reconstructed all 157 saved feature fingerprints, states, eligibility sets
  and near-limit predictions. Original app templates/ports restored, eleven
  app pods healthy, no faults/probes, both monitoring targets up, private HTTPS
  200, and Mithil's persistent grant retained.

See [the results, limitations and dataset identity disclosure](CCT-10_FORECAST_REPLICATION.md).
The owner campaign's `k-01` is identified by its campaign and receipt hash;
the different shared-PC `near08/k-01` failed coverage and remains excluded.

## Shared-PC reproduction — November 28, 2026

PR #18 is merged at `a49aaf5`. The saved real-run demo reproduced byte for byte
on Mithil's PC, and the independent recorded replay audit matched all 36 SERVER
spans, 42 metric points and 14 selected logs. All 112 tests pass, including the
live-ingestion, comparison and concurrent reference checks. These automated results do not invent individual
teammate sign-offs.

Two [continuous pod-gauge measurements](CCT-06_LIVE_INGESTION.md) each reconciled
330 Kafka messages with 660 persisted metric rows and passed a clean checkpoint
restart. Observation-to-Parquet p95 was 5.43 and 4.02 seconds. Application
trace/log streaming and feature-publication latency remain outside this scope.

Owner-authorized experiment access and the original November 28 campaign are
now available on this PC. All 210 retained artifact hashes match the published
manifest. The [detailed saved demo](demo-detail/index.html) displays the exact
53-by-10 independent health-label matrix. A fresh six-method comparison has
one independently verified held-out test with 50 timely decisions. The new
near-limit warning rule scored F1 0.0, with 0 true positives, 3 false positives
and 9 false negatives; all five frozen baselines also scored F1 0.0, with
0 true positives and 9 false negatives. A second test failed during warm-up;
its replacement completed a fault/recovery cycle but failed the final trace
coverage gate, so neither contributes forecast scores. See the
[protocol and attempt record](CCT-10_VALIDATION.md#remote-collector-retry-november-28).
The [shipping-target live trial](evidence/CCT-07-shipping-trial-20261128.json)
passed: median caller RPC latency 0.2115 → 108.8 → 0.217 ms, all 15 admission
checks behaved as expected, and the temporary policy was restored. Final
read-only verification found eleven healthy single-container application pods,
no active faults and a working private HTTPS endpoint. No personal teammate
sign-off is claimed. The owner-authorized access grant remains.

## Owner-run integration update — November 28, 2026

The technical follow-up to the pilot is complete; these checks do not record
personal teammate acceptance or establish generalized forecasting accuracy.

- **Fresh fixed-rule assessment:** a separate frozen comparison completed one
  catalog validation, one catalog test and one shipping test. All six methods
  scored 30-second micro F1 0.0. The candidate added 1 and 6 false service/cutoff
  predictions in the two tests, without a correct warning. Effect, recovery,
  independent coverage and full restoration passed. The earlier aborted attempt
  is retained separately. [Protocol and results](CCT-10_FRESH_COMPARISON.md)

- **CCT-03/04/10 coverage and calibration:** 70,200 independently reconciled
  healthy SERVER calls; 59 qualifying healthy windows for each of ten services;
  training-only native/reference thresholds frozen before reserved faults.
- **CCT-07/08 repeatability:** three fresh scoped 30-second productcatalog-delay
  trials passed effect, automatic recovery, full post-recovery observation and
  cleanup. All three were run with owner assistance, rather than attributed to
  Komalika personally.
- **CCT-10 assessment:** 1,600 complete held-out service/windows; 1,548 scorable
  native/reference labels agree and 52 remain unknown. Original prospective
  evaluations are retained. A separately frozen final-trial outcome check gives
  30-second F1 0.0 for all five baselines, so no successful warning is claimed.
- **CCT-04 overhead:** matched 900-second off/on measurements passed with zero
  failed requests; p95 21 → 32 ms. One pair describes runtime tracing/export,
  rather than the entire monitoring stack's cost.
- **CCT-05/06 fault replay:** the earlier real pilot passed Kafka → Spark →
  Parquet, restart and full rebuild in [PR #16](https://github.com/maitreya-v/cloud-chaos-twin/pull/16).
- **Shared deployment:** original templates/ports restored; 11 healthy app pods,
  no remaining faults/reference proxies, both monitoring targets up and private
  HTTPS responding.

See [results, limitations and run IDs](CCT-10_STATUS.md),
[validation protocol](CCT-10_VALIDATION.md),
[paired tracing record](CCT-04_PAIRED_OVERHEAD.md) and
[sanitized validation evidence](evidence/CCT-10-validation-20261128.json).
Earlier dated entries below retain the status at those milestones.

Update these checkboxes through pull requests. Owners are from the proposal; GitHub handles have not yet been collected, so no automatic account assignments are configured.

## Initial setup

- [x] Create repository structure, onboarding, and contribution guide.
- [x] Add normalized-span contract and synthetic fixture.
- [x] Add runnable offline graph/summary report and validation checks.
- [x] Add initial infrastructure/observability/fault templates.
- [ ] All teammates can access the repository and run the offline demo.
- [x] Record Maitreya's hardware and select the initial staged experiment host; see [CCT-01 host record](CCT-01_HOST_SETUP.md). Other teammates' hardware remains uncollected.
- [ ] Validate a pinned live stack; record exact versions.

## First deliverables

| ID | Owner | Task | Depends on | Done when |
| --- | --- | --- | --- | --- |
| CCT-01 | Maitreya | Hardware inventory and host selection | Team replies | OS/architecture/RAM/disk recorded and host chosen |
| CCT-02 | Maitreya | Pin and deploy Online Boutique | CCT-01 | Browsing/cart/checkout and 15-minute baseline succeed |
| CCT-03 | Merul | Collector, trace propagation, Jaeger | CCT-02 | Complete traces for the three core user journeys |
| CCT-04 | Merul | Metrics, logs, schema review | CCT-02 | Timestamped service data matches workload activity |
| CCT-05 | Param | Kafka ingestion from a sample | Schema review | Read/write/replay a sample with recorded counts |
| CCT-06 | Param | Spark normalization and Parquet | CCT-05 | Correct feature rows; restart does not double counts |
| CCT-07 | Komalika | Scoped fault and recovery check | CCT-02 | Effective fault interval and cleanup verified three times |
| CCT-08 | Komalika | Experiment runner and manifest | CCT-07 | Warm-up/baseline/fault/recovery recorded automatically |
| CCT-09 | Mithil | [Completed: real trace graph and baseline metrics](CCT-09-10_ANALYTICS.md#cct-09-recorded-run-acceptance) | CCT-03 | Service edges verified against request traces |
| CCT-10 | Mithil + Merul | Health labels and forecast timing | CCT-04, CCT-08 | Cutoffs, labels, missing-data rules, and horizons documented |
| CCT-11 | Maitreya + all | First integrated demo | CCT-06, CCT-08, CCT-09 | One saved real run reproduces a graph and timeline |

### CCT-01 progress — 2026-09-20

Maitreya's host inventory, host selection, and prerequisite setup are complete. The Apple M5 Mac (16 GiB RAM, 10 cores, approximately 335 GiB free after setup) is selected for initial staged development and experiments. Docker's container test passed; the pinned Kubernetes 1.36.4 node and all nine system pods are Ready; a disposable pod passed the cluster DNS check. The [host record](CCT-01_HOST_SETUP.md) links the measured evidence and activation instructions. Team-wide hardware collection is still pending; no other member's capacity has been assumed.

### CCT-02 progress — 2026-09-20

Completed locally: pinned Online Boutique v0.10.7 is deployed with native ARM64 images on the selected Mac. Browsing, cart quantity changes, and simulated checkout passed. The nominal 15-minute baseline completed with five users, 1,000 successful requests, 46 checkouts, no new restarts, and 79.5% minimum VM memory headroom. The [deployment record](CCT-02_LOCAL_DEPLOYMENT.md) documents the 1.062 ms timer discrepancy, accepted precision tolerance, cleanup correction, and [measured evidence](evidence/CCT-02-maitreya.json). The full-stack acceptance gate remains open.

### Private-access progress — 2026-09-21

Private Boutique HTTPS, the official authenticated Kubernetes proxy, and the approved individual permissions are installed. The owner's sign-in works through Tailscale; all 11 application pods are healthy. Forty authorization checks and twenty integration/admission checks passed. The owner sent the four approved Member invitations, and the reloaded console confirms all four are Invited as Members. Acceptance, any required owner approval, and a teammate test from another Internet connection remain pending. See the [connection guide](PRIVATE_ACCESS.md) and [sanitized evidence](evidence/PRIVATE_ACCESS-maitreya.json).

Param can start with fixtures while live collection is being built. Mithil can use the existing synthetic graph interface before real traces arrive. Maitreya supports dashboard wiring; Param supports evaluation tables; Merul reviews telemetry and health labels.

## Weekly gates

| Week | Required evidence |
| --- | --- |
| 1 | Healthy testbed, selected host, scoped fault compatibility |
| 2 | Traces/metrics/logs and repeatable fault/recovery walkthrough |
| 3 | Kafka -> Spark -> Parquet on real data, healthy service graph |
| 4 | Validated fault library, schemas, labels, and cleanup |
| 5 | Pilot dataset and experiment-to-graph MVP |
| 6 | Root-cause/cascade baselines and cutoff-aware forecast protocol |
| 7 | Main experiments, controls, repeated and reserved test runs |
| 8 | Accuracy, replay/scale benchmarks, failure analysis |
| 9 | Feature freeze, report, dashboard, demo rehearsal |
| 10 | Reproduction, buffer, final packaging |

Do not mark tasks complete solely because a manifest exists. Link the observed run, output, or reproducible check that passed its gate.

### Merul's telemetry implementation, 2026-11-24

CCT-03 and CCT-04 have a namespace-scoped Collector/Jaeger/Prometheus pilot, tracing patches for three missing emitters, a three-journey verification Job, selected-log capture, pod-state gauges and a proposed Kafka encoding. CCT-10 has an executable candidate health rule and cutoff contract for Mithil's review. The [runbook](../observability/README.md) includes the local fixture ablation, owner review, live acceptance checks and recovery. Merul reported opening Boutique from his Mac. Kubernetes identity, native builds, live coverage, overhead, broker receipts and integration evidence remain open.

### Telemetry verification on November 25, 2026

CCT-03 passed the three live journey checks. Maitreya's [host rollout record](CCT-03_TRACING_ROLLOUT.md) reports 15 expected service relationships across browse, cart and checkout. Merul independently repeated the shopping journeys. For CCT-04 he verified service-counter activity, pod gauges, and selected timestamped frontend and checkout logs. The measured receipt records OTLP acceptance and the change in the Collector's exported-log count. The [runbook](../observability/README.md#record-an-independent-shopping-verification) explains how to reproduce the check and retain the receipt locally.

Maitreya and Merul still need paired off/on workload measurements for collection overhead. Kafka/Spark reconciliation and CCT-10 health-label calibration have separate acceptance criteria.

### Param's pipeline implementation — November 25, 2026

CCT-05 and CCT-06 now have a versioned Kafka replay implementation, Spark normalization and five-second feature windows, Parquet output, a receipt adapter and a synthetic scale benchmark. Offline tests, local broker/Spark synthetic acceptance, three scale points and recorded healthy-data replay passed. Fault-run replay and final evaluation remain open. See the [implementation and acceptance record](CCT-05-06_PIPELINE.md). Merul's summary is upstream evidence; the separately supplied measured archive was used for healthy-data replay.

### Mithil's analytics implementation — November 25, 2026

CCT-09/CCT-10 now have executable dependency graphs and baseline metrics, recorded-receipt/Parquet adapters, training-only health calibration, two root rankings, five cascade methods, independent-outcome evaluation, control alarms and a graph/timeline report. Reproduce the synthetic workflow with `python3 -m analytics demo` and run the repository tests. See [Mithil's handoff](CCT-09-10_ANALYTICS.md) and [runbook](../analytics/README.md).

CCT-09 real acceptance subsequently passed on Merul's saved measured receipt: 4/4 browse, 2/2 cart and 9/9 checkout required relationships; 10 services, 36 server spans and 13 distinct service edges, with no missing parents. The graph and baseline summaries reproduce under `outputs/analytics-real/`. See the [hashed acceptance evidence](evidence/CCT-09-mithil-real.json).

CCT-10 remains open: independently verified health windows, completed fault datasets, Merul's joint review and whole-run calibration/evaluation are still required. Incomplete pipeline windows stay unknown, and retrospective replay is not evidence of live warning.

### CCT-10 handoff validation — November 26, 2026

Merul's handoff reproduces correctly from the measured archive and matches the CCT-09 service counts/errors/p95. Its ten rows cover one five-second interval with 1–13 requests per service, no verified complete coverage or in-window readiness/restart deltas, and no fault/recovery record. Zero windows qualify for calibration. Collection and join scripts are now included for the next run; shared-cluster validation remains pending. See [current status and owner dependencies](CCT-10_STATUS.md) and [validation evidence](evidence/CCT-10-handoff-validation.json). CCT-10 remains open.

### CCT-07 host readiness — November 27, 2026

Maitreya installed the pinned native Chaos Mesh 2.8.8 controller/daemon and constrained experiments to the application namespace. A disposable 10-second delay verified injection, automatic recovery and cleanup; all 28 authorization checks and 23 admission dry runs passed. Komalika has the initial bounded NetworkChaos pilot permissions and monitoring access. See the [setup, limits and pilot commands](CCT-07_CHAOS_SETUP.md) and [sanitized evidence](evidence/CCT-07-chaos-mesh-setup.json). CCT-07 still requires her three recorded Boutique fault/recovery runs. CCT-08's experiment runner remains open.

### November 28 saved-run demo and independent review

Merul packaged the final delay trial and independently verified the November 25 replay and paired overhead arithmetic. The owner subsequently supplied the original hash-checked five-second labels in `data/recorded/`; the default public demo now includes the full service matrix and reproduces byte-for-byte. The new 30-second candidate has now been evaluated on fresh catalog/shipping runs with negative results; personal joint review is not implied. [Reproduction and ownership](CCT-11_SAVED_RUN.md)
