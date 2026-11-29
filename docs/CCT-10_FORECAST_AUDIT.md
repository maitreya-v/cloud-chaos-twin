# Audit of the 30-second forecast

Merul checked the shared-PC catalog test against the other published catalog and shipping trials. No measured held-out run examined here showed a positive 30-second F1 for the fixed near-limit rule or any of the five baselines. The local replay reproduced two higher numbers with different meanings: retrospective health-label agreement, and graph forecasting on an invented cascade.

## Held-out results

Run IDs below have prefix `cct-probe-cct10-test-`. Counts are true positives / false positives / false negatives over service–cutoff pairs. The five baselines are no additional impact, reverse one-hop, reverse reachability, distance-weighted and temporal risk. Every baseline has the same counts within each row.

| Run suffix | Target | Decisions | Near-limit TP / FP / FN | Each baseline TP / FP / FN | Micro F1, all six | Forecast coverage |
| --- | --- | ---: | --- | --- | ---: | --- |
| 20261128j-01 | Catalog | 50 | 0 / 3 / 9 | 0 / 0 / 9 | 0.0 | 65% mean across cutoffs |
| 20261128e-01 | Catalog | 53 | 0 / 1 / 14 | 0 / 0 / 14 | 0.0 | 449 / 510 pooled |
| 20261128e-02 | Shipping | 53 | 0 / 6 / 20 | 0 / 0 / 20 | 0.0 | 439 / 504 pooled |

For the shared-PC test, three cutoffs account for the nine scorable onset instances. Horizons overlap. All six methods have zero matched warnings, an empty signed lead-time distribution and an undefined median. The candidate also produced six false-positive service/cutoff observations in the shipping test’s no-fault control intervals. The public shared-PC receipt gives mean coverage without pooled service counts. [Shared-PC receipt](https://github.com/maitreya-v/cloud-chaos-twin/blob/54df21e5be6901da23681c37a25e6c3842902b53/docs/evidence/CCT-10-near07-partial-20261128.json) · [Other fresh campaign](evidence/CCT-near-limit-fresh-20261128.json)

**Eligibility and outcomes.** The inspected revisions use identical forecast, native health-rule and evaluation source files. Each method first considers services classified healthy with data available at the decision cutoff. The independent reference must also classify a service healthy at that cutoff. The evaluator then looks 30 seconds ahead for its first confirmed affected window. Under `observed-pending-v2`, a first breach can await confirmation if adjacent windows have adequate complete evidence. Missing evidence censors that service. Warning lead is the confirmed onset time minus actual emission time. Each trial has its own eligible services, cutoffs and outcomes; identical code does not establish identical input rows across trials. [Forecast](../analytics/forecast.py) · [Outcome scorer](../analytics/evaluate.py)

**Coverage, effect and restoration.** The shared PC reports full independent capture coverage for `j-01`. Median caller latency went from 0.274 to 105.2155 and back to 0.283 ms. Its next test, `j-02`, stopped during warm-up before injection. The enclosing campaign failed and recorded zero restoration errors. A replacement, `k-01`, recovered from the fault but lacked 24 of 5,454 workload traces and was excluded. Both `e` held-out runs passed independent coverage, effect and recovery; the campaign records restored settings. Fresh capture coverage and the fraction eligible for scoring at a cutoff have different denominators. [Shared-PC protocol and exclusions](https://github.com/maitreya-v/cloud-chaos-twin/blob/54df21e5be6901da23681c37a25e6c3842902b53/docs/CCT-10_VALIDATION.md) · [Replacement receipt](https://github.com/maitreya-v/cloud-chaos-twin/blob/54df21e5be6901da23681c37a25e6c3842902b53/docs/evidence/CCT-10-near08-failed-20261128.json)

## Where F1 of 1.0 came from

- **Recorded label agreement.** Recounting `cct-probe-cct10-test-20261128c-02` gave 16 matching affected labels, 478 matching healthy labels and 36 unknown or censored service-windows. All 530 observations came from 53 frames and ten services. F1 was 1.0 among comparable labels. Both channels classify the same window after data finalization. The original five methods separately scored 0.0 at 30 seconds under the supplementary policy. The strict policy’s mean cutoff F1 was undefined for those methods. This older run informed near-limit development. [Actual label file](../data/recorded/cct-validation-20261128-04/runs/cct-probe-cct10-test-20261128c-02/heldout-label-validation.json) · [Original and supplementary scores](evidence/CCT-10-validation-20261128.json)
- **Synthetic graph forecast.** The fixture starts with payment already affected and checkout and frontend healthy. It explicitly makes those two services unready within the next 30 seconds. A local replay held the prediction, cutoff, two eligible services and invented outcomes fixed and evaluated strict-v1 and observed-pending-v2 separately. Reverse reachability, distance-weighted and temporal risk each got 2 / 0 / 0 and F1 1.0 under both policies. Reverse one-hop got 1 / 0 / 1. Near-limit and no-additional each got 0 / 0 / 2. All six had 100% coverage on this one invented cutoff. Real warning lead time cannot be measured from its replay clock. [Fixture](../analytics/demo.py)

## Source and file hashes

The reporting commit for `j-01` is `f4ce8f463f3ff1b4c729341a18b3f1604b6924b9`. The source snapshot inspected before that report is `234cf05b647a44e29fccb4170e8e120891fe22e8`. The public partial receipt does not identify the exact capture checkout. The `e` campaign’s five frozen implementation hashes match `da308a71f97bbdb21e2059aed287e73ad70a3288`. The collection runner differed between those snapshots; the documented worker limits were 24 for the shared-PC retry and 32 for the other campaign. The published sources and aggregates support an implementation and arithmetic audit. This machine had no raw fresh decisions or independent service-window files for those trials to replay service by service.

| Shared-PC file | SHA-256 | Verification |
| --- | --- | --- |
| Published near07 partial receipt | `4767754eb3ff5d90295d17737e9043c5ae7cbf750d5a4c4a3339107ba3e03fc2` | Hashed locally |
| Campaign receipt.json | `a92ee282e1636d965ca472ae0d19b0b3343f0b4defe3b7168f67064abd8caa80` | Listed by publisher |
| Frozen near-limit-plan.json | `0a4d76d0932bb3fd89c32bc435beafb65351431561c1426943fba186a9e67bcb` | Listed by publisher |
| j-01 run receipt.json | `ee4b120c9277a89cba8777d8b16c7e58ae04bf9b66947929298425dae40598ae` | Listed by publisher |
| j-01 near-limit-evaluations.v2.json | `7b5bcfd35f2e7579f1ad7ece86a110e44d66db0f894a3f1aee72004e656982e9` | Listed by publisher |
| j-01 prospective-decisions.jsonl and reference-service-windows.reviewed.json | Unavailable | Individual hashes omitted from the public partial receipt |

The public `e` campaign receipt hashes to `f13aeef0517976cfb8d89bf8cccfa55f24cd9d8f80f9e88f506136a03132df41`. Its artifact manifest includes the original predictions, native and independent windows, calibration, per-run evaluations, and campaign and run receipts. The original `c-02` label file hashes to `996b33aaf1ab3a97be23790572e529550f70e61e11e430d02e65b30276f6f025`.

## Reproduce the audit

From the repository root, fetch the shared-PC receipt revision if it is absent in the clone. The remaining commands run offline with Python 3.9+.

```sh
git fetch origin refs/pull/22/head
mkdir -p outputs/forecast-audit/published
git show 54df21e5be6901da23681c37a25e6c3842902b53:docs/evidence/CCT-10-near07-partial-20261128.json > outputs/forecast-audit/published/CCT-10-near07-partial-20261128.json
python3 scripts/audit_30s.py --shared-receipt outputs/forecast-audit/published/CCT-10-near07-partial-20261128.json --output outputs/forecast-audit
```

`results.json` contains the measured arithmetic, label recount and both synthetic comparisons. The synthetic directory contains the actual replay prediction, calibration, invented windows and both evaluation files. Their emission times describe this offline execution. No model selection or new fault trial was part of this audit.
