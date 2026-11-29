# Cloud Chaos Twin: Project Achievements

**AMS 560.01 / CSE 542.01 · Group 1 · Stony Brook University · Fall 2026**  
Maitreya Vaghulade, Merul Shah, Param Shah, Komalika Acharya and Mithil Bavishi

## Overview

Cloud Chaos Twin is a reproducible environment for observing how a controlled service fault affects an online shopping system. The team deployed Online Boutique on Kubernetes, connected distributed traces, service metrics, selected logs and pod-state observations, and built a saved demonstration that follows a fault from injection through recovery. The project turns a shopper's request into a verified service graph and links changes in service health to measured fault intervals.

## Verified service visibility

The tracing implementation follows span ancestry across browse, add-to-cart and checkout requests. Live journey checks verified **all 15 expected service relationships**: four for browse, two for cart and nine for checkout. An independent shopping capture matched **36 server spans, 42 metric points and 14 selected logs** to the published replay. The resulting graph and telemetry can be rebuilt from recorded evidence without access to the original cluster.

## Controlled faults and recovery

Three reserved catalog-delay trials reproduced a clear effect and recovery. Median caller RPC latency, in milliseconds, was:

| Trial | Before fault | During fault | After recovery |
| --- | ---: | ---: | ---: |
| Validation | 0.263 | 104.243 | 0.263 |
| Test 1 | 0.268 | 106.002 | 0.261 |
| Test 2 | 0.274 | 106.930 | 0.282 |

The final catalog trial included **5,415 calls before injection, 1,350 during the observed delay and 5,400 after recovery**. A separate shipping-service trial also passed its fault-and-recovery check, with median caller RPC latency of **0.2115 → 108.8 → 0.217 ms**. These trials show that the experiment runner can apply a bounded fault, measure its effect and confirm the return to baseline behavior.

## Independent health evidence

Health thresholds were fitted from a separate healthy run with **59 qualifying five-second windows per service** across ten services. The reserved campaign produced **1,600 held-out service-windows**. Native and independent health labels agreed on **all 1,548 scorable windows**; the other 52 were recorded as unknown or censored. Across healthy training and the three reserved trials, the independent ledger reconciled **265,212 server calls**. The published saved run includes the exact five-second health-label matrix and a timeline of the controller events, measured service behavior and recovery.

## Data pipeline and reproducibility

The project replays recorded traces, metrics, logs and experiment events through **Kafka, Spark and Parquet**. Recorded fault replay, process restart and a full rebuild passed verification. Two continuous pod-gauge runs each reconciled **330 Kafka messages and 660 persisted measurements**. Their observation-to-Parquet p95 delays were **5.43 seconds and 4.02 seconds**.

The offline demo and its guide let a reviewer inspect the verified service graph, fault timing, health observations and recovery from one real trial. The repository also contains the experiment inputs, evidence receipts, reproduction commands, slides and full technical report. Together, these artifacts make the principal measured results reviewable without repeating a live cluster experiment.

## Project outcome

Cloud Chaos Twin demonstrates an end-to-end method for reconstructing a distributed shopping request, introducing a controlled service fault, checking its impact against independent telemetry and presenting the recovery in a reproducible saved run. Its strongest result is the agreement between request-linked traces, independent measurements and five-second service-health observations across the recorded campaign.

In a subsequent frozen replication, the near-limit candidate warned of one frontend impact 26.318 seconds ahead of the independently confirmed onset. It scored micro F1 0.105263 (1 TP, 3 FP, 14 FN) on that test and 0.0 on its paired held-out test. All five baselines scored 0.0 in both. The feature window had already crossed the warning threshold before the fault request. [Results and provenance](../CCT-10_FORECAST_REPLICATION.md) · [Independent packet reproduction](../evidence/CCT-10-submission-reproduction.json)

**Evidence:** [full technical report](report.md) · [validation status](../CCT-10_STATUS.md) · [pipeline measurements](../CCT-06_LIVE_INGESTION.md) · [saved-run demo](../CCT-11_SAVED_RUN.md)
