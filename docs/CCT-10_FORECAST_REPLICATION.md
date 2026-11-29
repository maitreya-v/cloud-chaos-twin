# Cloud Chaos Twin forecast investigation - November 28, 2026

The historical audit found no stronger verified 30-second forecasting run. Four valid archived evaluations reproduce exactly from their saved predictions and independent windows. The earlier label F1 of 1.0 measures retrospective native/reference health-label agreement. Its source explicitly says `warning_lead_time_claimed=false`.

Fresh test `cct-probe-cct10-test-20261128k-02` produced one correct frontend warning, three false predictions and fourteen misses: mean cutoff F1 0.071429 and micro F1 0.105263, with 26.318 seconds of signed lead. The other fresh test and validation scored F1 0.0. This small positive case does not establish general accuracy; all reserved runs remain included and no rule was selected from their outcomes.

## Policy and data comparability

The health, forecast, scoring and live eligibility source files match GitHub snapshot `4230edcea6bc6c5e6967ccc4a3a0ede68ec0a7bb` byte-for-byte. Five additional health/graph/join dependencies also match. The declared roster is the same ten application services; Redis is excluded. Each channel retains its own original training-only latency thresholds, fitted on 59 qualifying five-second windows per service. The near-limit threshold stays 0.8, the horizon stays 30 seconds and scoring stays `observed-pending-v2`.

Only services healthy at the actual cutoff are eligible. Independent baseline/outcome unknowns censor scoring, and a fully observed first breach may await confirmation under v2. All six methods are checked against identical scorable services, censored services and actual outcomes at each cutoff. Different runs have different timestamps, observations and eligibility sets: matching source policy does not make them identical examples.

The shared-PC run `cct-probe-cct10-test-20261128j-01` is published with near-limit TP/FP/FN 0/3/9, each baseline 0/0/9, F1 0.0 and mean cutoff coverage 65%. Its raw prediction and independent-label files are absent here. We checked the published receipt and hashes, but cannot independently rebuild that run or assert exact per-cutoff population equality. Mean cutoff coverage and pooled scorable/eligible coverage are distinct metrics.

## Dataset identity

A separate shared-PC failed capture also used the short ID `cct-probe-cct10-test-20261128k-01`. It belongs to `cct-validation-20261128-near08`, has receipt SHA-256 `02f5afd6acc02f8f072f9be15de74ae7550359bafce800e06072c87f4a1a1f10`, and lacks 24 of 5,454 traces. It remains excluded. Our physically separate fresh capture belongs to `cct-validation-forecast-rerun-20261128-01`, has 5,400 fully reconciled requests and receipt SHA-256 `c70c7ee9d0a189336b782b3d196bca56fb06d4ee4dc1f9e4c9f96e7571cfc9de`. Its data were not imported from that failed attempt. Use campaign plus run ID plus receipt hash; do not combine these by their short ID alone. Original source IDs and files are preserved. The positive case is the owner campaign’s `k-02`. Future reservations should use host-qualified suffixes.

## Frozen fresh replication

Experiment source: [`a3f1acdb119ef8ab1315c8824bec3f0d33fee172`](https://github.com/maitreya-v/cloud-chaos-twin/tree/a3f1acdb119ef8ab1315c8824bec3f0d33fee172). The intent and campaign split were fixed before collection. This is an unchanged-rule replication with 24 worker slots, the same fixed five-journey/second arrival schedule and the same resource and abort limits. No new rule was fitted and no threshold was tuned on these tests.

A merge incompatibility in the runner options/capture arguments was repaired before this freeze. It is separate from the shared-PC test result and does not change forecast or health/scoring code. The repair is covered by a pre-mutation capture-interface check and clean-archive tests.

### Validation: `cct-probe-cct10-validation-20261128k-01`

| Method | TP | FP | FN | Micro F1 | Mean cutoff F1 | Scorable / eligible | Pooled coverage | Mean cutoff coverage | Signed correct-warning times (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | --- |
| distance_weighted | 0 | 0 | 15 | 0.000000 | 0.000000 | 452 / 512 | 0.882812 | 0.886792 | [] |
| near_limit | 0 | 1 | 15 | 0.000000 | 0.000000 | 452 / 512 | 0.882812 | 0.886792 | [] |
| no_additional | 0 | 0 | 15 | 0.000000 | 0.000000 | 452 / 512 | 0.882812 | 0.886792 | [] |
| reverse_one_hop | 0 | 0 | 15 | 0.000000 | 0.000000 | 452 / 512 | 0.882812 | 0.886792 | [] |
| reverse_reachable | 0 | 0 | 15 | 0.000000 | 0.000000 | 452 / 512 | 0.882812 | 0.886792 | [] |
| temporal_risk | 0 | 0 | 15 | 0.000000 | 0.000000 | 452 / 512 | 0.882812 | 0.886792 | [] |

5,430 HTTP operations, 0 failures; 65,160 independently matched SERVER calls; 530 complete measured service-windows. Caller median latency: 0.262000 ms healthy, 108.326500 ms during observed injection, 0.265000 ms recovered.

### Test: `cct-probe-cct10-test-20261128k-01`

| Method | TP | FP | FN | Micro F1 | Mean cutoff F1 | Scorable / eligible | Pooled coverage | Mean cutoff coverage | Signed correct-warning times (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | --- |
| distance_weighted | 0 | 0 | 15 | 0.000000 | 0.000000 | 449 / 511 | 0.878669 | 0.881402 | [] |
| near_limit | 0 | 1 | 15 | 0.000000 | 0.000000 | 449 / 511 | 0.878669 | 0.881402 | [] |
| no_additional | 0 | 0 | 15 | 0.000000 | 0.000000 | 449 / 511 | 0.878669 | 0.881402 | [] |
| reverse_one_hop | 0 | 0 | 15 | 0.000000 | 0.000000 | 449 / 511 | 0.878669 | 0.881402 | [] |
| reverse_reachable | 0 | 0 | 15 | 0.000000 | 0.000000 | 449 / 511 | 0.878669 | 0.881402 | [] |
| temporal_risk | 0 | 0 | 15 | 0.000000 | 0.000000 | 449 / 511 | 0.878669 | 0.881402 | [] |

5,400 HTTP operations, 0 failures; 64,800 independently matched SERVER calls; 530 complete measured service-windows. Caller median latency: 0.262000 ms healthy, 105.409500 ms during observed injection, 0.265000 ms recovered.

### Test: `cct-probe-cct10-test-20261128k-02`

| Method | TP | FP | FN | Micro F1 | Mean cutoff F1 | Scorable / eligible | Pooled coverage | Mean cutoff coverage | Signed correct-warning times (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | --- |
| distance_weighted | 0 | 0 | 15 | 0.000000 | 0.000000 | 440 / 490 | 0.897959 | 0.901961 | [] |
| near_limit | 1 | 3 | 14 | 0.105263 | 0.071429 | 440 / 490 | 0.897959 | 0.901961 | [26318] |
| no_additional | 0 | 0 | 15 | 0.000000 | 0.000000 | 440 / 490 | 0.897959 | 0.901961 | [] |
| reverse_one_hop | 0 | 0 | 15 | 0.000000 | 0.000000 | 440 / 490 | 0.897959 | 0.901961 | [] |
| reverse_reachable | 0 | 0 | 15 | 0.000000 | 0.000000 | 440 / 490 | 0.897959 | 0.901961 | [] |
| temporal_risk | 0 | 0 | 15 | 0.000000 | 0.000000 | 440 / 490 | 0.897959 | 0.901961 | [] |

5,421 HTTP operations, 0 failures; 65,052 independently matched SERVER calls; 530 complete measured service-windows. Caller median latency: 0.263000 ms healthy, 107.480000 ms during observed injection, 0.266000 ms recovered.

## Verification, interpretation and files

The complete raw trace/counter/log reconciliation was rerun uncached and reproduced the saved independent pairs. Every saved evaluation was rebuilt from the original prediction and independent-window files. Effect, automatic recovery, post-recovery observation and clean restoration passed. Full trace coverage is distinct from the fraction of future health outcomes that can be scored.

Counts are service/cutoff instances; overlapping horizons can count the same onset repeatedly. Signed warning time is the independent confirmed onset minus actual prediction-emission time for a correct prediction. An empty list means there were no correct warned onsets; it does not mean a measured zero-millisecond lead. Empty/empty F1 remains undefined. Direct trace-query forecasting does not establish warnings through Kafka/Spark or general accuracy.

Historical failed/partial attempts remain separately named in the repository and in the historical audit. No failed attempt is relabeled as a successful test. The original strict-unknown evaluations and observed-pending-v2 evaluations are separate files; no policy is silently substituted.

The private ZIP contains the full campaign, exact per-run evaluation/capture receipts, original `prospective-decisions.jsonl`, independent `reference-service-windows.reviewed.json`, explicit label timelines in `heldout-label-validation.json`, frozen calibration/plan, raw coverage evidence and the pinned source archive. `manifest.json` and `SHA256SUMS` provide SHA-256 for each file. Credentials, kubeconfigs and the `.local` directory are excluded.

[Fresh metrics, diagnostics and hashes](evidence/CCT-10-forecast-replication-20261128.json) · [Historical rescore and source-policy audit](evidence/CCT-10-forecast-comparability-20261128.json)

To reproduce the fresh scores from the packet, extract its source archive, then run from that source root:

```sh
python3 -m analytics.campaign_compare /path/to/campaign --output /path/to/rebuilt.json
```

## Selected evidence hashes

Experiment source commit: `a3f1acdb119ef8ab1315c8824bec3f0d33fee172`

Campaign: `cct-validation-forecast-rerun-20261128-01`. Positive run: `cct-probe-cct10-test-20261128k-02`.

| File | SHA-256 |
| --- | --- |
| Final private ZIP | `5a687e3815e5d6ca797106eb9db19f9c3a88ce6ce25efb5791fd6d573f4fa7b3` |
| Campaign receipt.json | `cc0728e6dd5af116dfcd697e838b265829c72890528fa2a00b5ffc91ddc1ded7` |
| Positive-run receipt.json | `188fe002aa4a0977d7f594335ae05e2a16b15f7d76faa7deb17cd01769f6a12f` |
| Positive-run near-limit-evaluations.v2.json | `2e413c4240396e74861b77bf537e06a8c6ec810c100d141db6da7b00d7ae3ddf` |
| Positive-run prospective-decisions.jsonl | `d13474fa1fadf7edbb6b154aea84272e439eb10da5e3061b332954ba6af12d9b` |
| Positive-run reference-service-windows.reviewed.json | `2b8c3a907385d09aec8e674fa927a106e5986449f9463a0c03b1cdca0764835f` |
| Positive-run heldout-label-validation.json | `59dc0e1cb5f6f460c6835215a2063e9b348dd860c5b4c8f52bceb9f0429e94ac` |

The private ZIP contains the campaign and per-run files, plus a full `manifest.json` and `SHA256SUMS`. The first owner test and validation are retained alongside this small positive result. The shared-PC failed near08/k-01 capture remains a separate campaign and is excluded.


## Independent submission check

From the submission checkout, run the following command against the original evidence ZIP. It verifies the archive hash, checks all 231 SHA-256 entries, and rebuilds all six methods for validation and both tests from saved prospective decisions and independent windows. The [reproduction receipt](evidence/CCT-10-submission-reproduction.json) preserves the per-run counts, signed leads and evaluation hashes.

```sh
python3 scripts/verify_forecast_packet.py /path/to/cct-forecast-replication-20261128k-audit.zip
```
