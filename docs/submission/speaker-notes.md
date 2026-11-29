# Cloud Chaos Twin | Five-minute presentation

**Presenter:** Merul Shah, for Group 1. **Pace:** about 124 words per minute. Advance at the marked times. Each paragraph below is spoken text. The questions after the talk are for the three-minute discussion.

## Slide 1 · 0:00–1:10 · The gap

Imagine clicking checkout. The page spins, then the order goes through. As the operator, you want to know which service slowed down, who felt it, and whether you could warn the next service in time. A checkout timer alone can’t tell you.

Our project, Cloud Chaos Twin, uses a shopping application called Online Boutique. A single checkout can call the product catalog, payment and shipping services. We follow each request across those calls. Then we introduce a short, controlled delay at a known service and keep watching through recovery.

We set ourselves two tests. First, could we reconstruct the shopping path and show where the delay was visible? Second, using only information available at the time, could we identify which healthy service would become affected in the next thirty seconds?

## Slide 2 · 1:10–3:10 · What the team built and measured

These three numbers come from one real catalog run. Before the fault, the median call to the catalog took about a quarter of a millisecond. We added a hundred milliseconds of network delay to one catalog replica for thirty seconds. The measured median jumped to nearly one hundred and seven milliseconds. After recovery it returned to about a quarter of a millisecond. We counted calls wholly inside each phase.

My part was tracing, metrics, selected logs and verifying that the shopping requests connected to the right service evidence. We traced ten application services and checked fifteen expected relationships across browse, cart and checkout. A separate proxy gave us a second view of service health. Across the original three trials the two channels agreed on all 1,548 windows we could score. We kept the other 52 as unknown.

The saved demo lets you inspect a surprising detail. In this trial the network delay was on the catalog, but the independent rule never marked the catalog itself affected. Checkout, recommendation and the storefront showed affected windows. A caller waiting on the network can see a delay that the callee’s own timer misses. That’s one reason we kept both measurements.

Kafka and Spark replayed the telemetry into eleven Parquet tables. In two continuous runs using live pod gauges, the 95th-percentile delay from observation to storage was about five and four seconds. Application traces and logs have a recorded replay; their live processing delay remains an open measurement.

## Slide 3 · 3:10–5:00 · What improved, and what missed

On the left is a change we could verify. The baseline links only directly related server spans. In our three fixture journeys a client span sits between them. Direct matching therefore recovered zero of fifteen expected relationships. Walking back to the nearest server ancestor recovered all fifteen. The live shopping examples separately verified those same expected paths.

For forecasting, we froze a rule that warns when a healthy service reaches eighty percent of its latency or error limit. We compared it with five baselines, including a rule that never predicts another impact. All six saw the same eligible services and were scored against the same independent thirty-second outcomes within each test.

In the second replication test, the storefront was still healthy. Its response time had already reached 84 percent of its own limit. The rule warned, and the independent channel confirmed an impact 26.318 seconds later. One detail matters here. The warning actually came before the fault was requested. The timing earns a match under the frozen rule, but we cannot attribute that warning signal to the injected delay.

On that test the rule had one hit, three false positives and fourteen misses. Its micro F1 was about 0.105. All five baselines scored zero, and the candidate also scored zero in the companion test. An operator can replay the fault and its recovery, then check exactly when a warning was right. The next question is whether that one early warning repeats.


## Three-minute Q&A

**How can the health labels agree yet forecast F1 be zero?** The health check compares two channels after a five-second window finishes. A forecast must name a currently healthy service before its independently confirmed onset. The inputs, clock and denominators differ.

**What do the two F1 numbers mean?** In the positive run, the near-limit rule recorded 1 true positive, 3 false positives and 14 false negatives. Micro F1 is 2/(2+3+14) = 0.105263. Averaging the defined scores at individual cutoffs gives 0.071429. Three distinct service onsets produced 15 positive service/cutoff pairs because successive horizons overlap.

**Did the result repeat?** The other reserved replication test recorded 0/1/15, and the separate validation run recorded 0/1/15. The earlier two catalog tests and shipping test also had zero correct 30-second warnings. All five baselines scored zero in the replication. The independent outcomes were scorable for 449 of 511 eligible pairs in the first replication test and 440 of 490 in the second.

**What makes the evaluation different from showing a graph after a fault?** The plan and rule were frozen before fresh test collection. Decisions retain their actual emission times. Scoring uses independent outcomes and records coverage. An interrupted warm-up and a run missing 24 workload traces were excluded and retained as failed attempts.

**What did tracing cost?** In one matched five-user pair, request p95 increased from 21 to 32 ms, an 11 ms difference. Both phases completed with zero failed requests. A single sequential pair cannot estimate typical overhead across workloads.

**What experiment would change the conclusion?** Freeze a revised rule on validation data, reserve new healthy controls and held-out runs, and test a different failure mechanism. Report matched lead times, missed onsets, false alarms and coverage. The published trials cover network delay on one host.

[Saved demo and independent labels](../CCT-11_SAVED_RUN.md) · [Paired overhead](../CCT-04_PAIRED_OVERHEAD.md) · [Live ingestion measurements](../CCT-06_LIVE_INGESTION.md) · [Forecast replication](../CCT-10_FORECAST_REPLICATION.md) · [Earlier audit](../CCT-10_FORECAST_AUDIT.md)
