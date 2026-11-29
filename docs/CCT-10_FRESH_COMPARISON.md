# Fresh near-limit comparison - November 28, 2026

The fixed 0.8 near-limit candidate and all five existing methods were compared
on fresh prospective observations in campaign `cct-validation-near-20261128-02`.
All six methods scored **micro F1 0.0 at 30 seconds in each run**. The candidate
added false predictions without a correctly warned onset. These measurements
complete this bounded comparison; they do not establish useful advance warning.

## Frozen protocol and provenance

The plan was saved at `2026-11-28T20:43:14.463956Z`, before the first reserved
fault. It retains the 0.8 score threshold, 30-second horizon, implementation
hashes, split, targets and actual emission times. Healthy observations and the
native/reference threshold values were reused unchanged after full raw
reconciliation of training run `cct-probe-cct10-train-20261128b-01`. That run has
59 qualifying windows for every service. The original November 28 catalog
trials informed the candidate and are development evidence, not its fresh tests.

Validation and test IDs were reserved before capture. Validation remains a
separate partition; no validation/test average is used below. The supplementary
`observed-pending-v2` policy scores all six methods on identical cutoff-healthy
services, independent outcomes and censored observations. Original conservative
evaluations are also retained. Future fault metadata is used only to evaluate
outcomes and phase effects, never as a predictor input. No personal joint
teammate sign-off is implied by owner-assisted execution.

| Partition / run suffix | Target | Successful HTTP operations | Independently matched SERVER calls | Complete service-windows | Decisions |
| --- | --- | ---: | ---: | ---: | ---: |
| Validation / `20261128e-01` | productcatalogservice | 5,427 | 65,124 | 540 | 54 |
| Test / `20261128e-01` | productcatalogservice | 5,415 | 64,980 | 530 | 53 |
| Test / `20261128e-02` | shippingservice | 5,439 | 65,268 | 530 | 53 |

Full run IDs begin `cct-probe-cct10-validation-` or `cct-probe-cct10-test-`.
All three runs had zero failed HTTP operations and passed independent coverage,
fault effect, automatic recovery, post-recovery observation and cleanup.
Counts of calls and HTTP operations include warm-up; complete windows are from
the measured interval.

## Paired forecast results

The following counts are service/cutoff observations. Overlapping horizons can
count the same onset repeatedly; these are not independent fault incidents.

| Run | Candidate TP / FP / FN | Each of five baselines TP / FP / FN | Scorable / eligible | Candidate control FP observations |
| --- | --- | --- | --- | --- |
| Catalog validation | 0 / 0 / 14 | 0 / 0 / 14 | 460 / 520 (88.46%) | 0 over 29 control cutoffs |
| Catalog test | 0 / 1 / 14 | 0 / 0 / 14 | 449 / 510 (88.04%) | 0 over 29 control cutoffs |
| Shipping test | 0 / 6 / 20 | 0 / 0 / 20 | 439 / 504 (87.10%) | 6 over 28 control cutoffs |

The baselines are `no_additional`, `reverse_one_hop`, `reverse_reachable`,
`distance_weighted` and `temporal_risk`. All methods have zero true positives
and zero positive signed warning observations. The candidate's precision is
undefined when it predicts nothing and 0.0 in each test; its recall is 0.0.
Candidate empty/empty cutoffs number 49, 47 and 38 respectively. Full per-method
counts, eligible/censored denominators and original artifacts are retained in the
[sanitized receipt](evidence/CCT-near-limit-fresh-20261128.json).

Control cutoffs have their entire future horizon before injection or at least
30 seconds after observed recovery and before measurement ends. Six shipping
false-positive service/cutoff observations do not mean six independent alarms.
Short controls on one host cannot establish a long-run false-alarm rate.

## Second target, effect and recovery

Each intervention delayed one selected pod's outgoing traffic by 100 ms with
10 ms jitter for 30 seconds. The table reports caller RPC medians in ms; only
calls wholly inside a phase contribute.

| Run | Healthy | Observed injection | Recovered |
| --- | ---: | ---: | ---: |
| Catalog validation | 0.265 | 105.510 | 0.277 |
| Catalog test | 0.261 | 107.9295 | 0.261 |
| Shipping test | 0.367 | 101.508 | 0.3625 |

The shipping experiment was enabled by a temporary owner-only admission clause
for exactly `cct-shipping-delay`, shippingservice, 100 ms delay, 10 ms jitter and
30 seconds. Other targets, changed parameters and non-owner creation were
rejected in dry runs. The original admission policy was restored byte-for-byte
at the specification level; no teammate role was expanded by this helper.
Original application templates and Service ports were also restored. All eleven
app pods and monitoring were ready, no fault/probe remained and private HTTPS
returned 200 after the campaign.

## Failed attempt and workload capacity

The preceding campaign `cct-validation-near-20261128-01` is retained separately.
Its first catalog test stopped after arrival backlog exceeded the unchanged
500 ms limit. It had zero failed HTTP operations, but did not finish the declared
fault interval and is excluded from successful-repeat counts. Cleanup passed.
See the [failed-attempt receipt](evidence/CCT-near-limit-aborted-20261128.json).

The successful retry raised the maximum generator concurrency from 12 to 32.
The offered schedule remained 25 journeys per five seconds, started over 2.8
seconds, with the same container resource limits, warm-up, faults, fixed rule,
thresholds and abort conditions. The retry reserved entirely new IDs. This
capacity adjustment and the abandoned attempt are not hidden or pooled.

## Reproduction and limits

Use the archived raw campaign with its `near-limit-plan.json`, per-run
`near-limit-evaluations.v2.json`, prospective decisions and independent ledgers.
The reporter checks that current model/control hashes still match the frozen
plan and that every method used the same scorable outcomes:

```sh
python3 scripts/summarize_near_limit.py \
  outputs/validation/cct-validation-near-20261128-02
```

New live collection uses the owner runner with fresh IDs, `--near-limit`,
`--test-target shippingservice` and `--workers 32`; it changes shared resources
and must run in an exclusive experiment window. Reading the included receipt
does not require cluster access.

This study adds a second fault target, not a second failure mechanism. It is one
validation run and two tests on one host with unchanged healthy calibration.
Direct trace-query forecasts do not prove forecasting through Kafka/Spark.
Further method changes need a new freeze and fresh reserved whole-run tests;
these outcomes must not become their held-out test set.

For the independent comparison with the shared-PC test, see the [30-second forecast audit](CCT-10_FORECAST_AUDIT.md). It includes the published file hashes and separates live forecasts, retrospective labels and synthetic replay.
