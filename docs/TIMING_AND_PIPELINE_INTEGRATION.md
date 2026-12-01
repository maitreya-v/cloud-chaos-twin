# Timing prediction and certified processing inputs

Status: implementation work in progress after the broader requirements audit.
The earlier November 29 tag closes two measurements, not every capability in the
original plan. This branch does not claim full completion or fresh forecast
accuracy.

## Implemented and checked

`analytics/timing.py` adds a separate `trend_eta` method. It fits a robust
Theil–Sen slope to contiguous, complete, sufficiently sampled native windows
available at the prediction cutoff. It projects a strict latency-limit crossing
and the existing two-window confirmation rule. Flat, missing, late or unfit
history abstains. Its scores are projections, not probabilities. Actual emission
time is retained; a historical replay is never backdated as a live warning.

`analytics/timing_evaluate.py` preserves the original set/outcome scorer and
adds conditional time-to-impact absolute error. Missed impacts and censored
predictions remain separate. Existing baseline predictor/evaluator source and
published scores remain unchanged.

`select_timing_model.py` selects settings on disjoint original validation runs:
`20261128c-01` and `20261128e-01` for development training, and `20261128k-01` for
development validation. Saved timely feature fingerprints are rechecked; the
published held-out tests are rejected as selection inputs. The selected candidate
is [versioned](../configs/timing-model.candidate.json), with its
[development receipt](evidence/CCT-timing-development-20261129.json). Validation
scores are not fresh test results. The timing offset has only two matched
training cases and remains weakly supported.

`processing/certified.py` checks committed span identities, actual availability,
native values, complete parent ancestry, independently reviewed denominators
and fresh pod samples. It recomputes service windows and reapplies the original
coverage/readiness join. Missing, changed, late, stale or incomplete inputs are
rejected. A `complete=true` field alone cannot satisfy the adapter. A digest
binds record content; it is not a cryptographic source-identity claim.

## Reproduction

```sh
python3 -m unittest discover -s tests
python3 scripts/select_timing_model.py \
  --train outputs/validation/cct-validation-20261128-04/runs/cct-probe-cct10-validation-20261128c-01 \
  --train outputs/validation/cct-validation-near-20261128-02/runs/cct-probe-cct10-validation-20261128e-01 \
  --validation outputs/validation/cct-validation-forecast-rerun-20261128-01/runs/cct-probe-cct10-validation-20261128k-01 \
  --output outputs/timing-development/UNIQUE
```

Historical captures stay private. The model can be added to an ordinary analytics
prediction with `--timing-model configs/timing-model.candidate.json`. Use
`analytics evaluate --observed-pending` for the declared observed-pending-v2
comparison; the default legacy CLI policy remains explicit and unchanged.

## Still to finish

- Wire the actual independent coverage producer and committed-Parquet consumer
  into a running prediction session and measure its latency.
- Freeze that implementation and the candidate before reserved physical tests;
  retain controls, failures, exact scores and restoration evidence.
- Close the remaining original-plan fault/evaluation categories and final
  demonstration described in the [audit](REQUIREMENTS_AUDIT.md).

The test suite currently has 151 passing tests. This is software verification,
not a replacement for the outstanding live acceptance checks.
