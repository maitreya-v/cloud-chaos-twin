# Independent coverage and reserved-run validation

The owner-run campaign is implemented by `scripts/validate_cct10.py`. A campaign
is accepted only after its saved receipts pass; implementation alone does not
establish coverage, calibration or forecasting accuracy.

Before capture, the runner saves the exact application templates and Service
ports. A temporary untraced Envoy proxy in front of each of the ten services
records request starts and completions, W3C context, operation, status and
microsecond duration, without bodies or cookies. Separate proxy request and
completion counters must agree with every saved log event. Admin ports are
loopback-only. Proxy images are pinned to a verified native ARM64 digest.
Existing service connections are reset by a second rollout after port changes.

Coverage review requires stable pod identities, no in-flight requests or buffered
logs at snapshot boundaries, no logger failures, and one-to-one correspondence
between independent requests and native SERVER spans. Missing records, unknown
background requests, broken propagation, status mismatches and incomplete native
ancestry fail review. Full post-run reconciliation is repeated without the live
observer's caches. Actual review/availability timestamps are retained.

Healthy capture uses twelve bounded workers and an average of five complete
browse/cart/checkout journeys per second. Each epoch-aligned five-second group
starts 25 journeys over 2.8 seconds and then drains. Warm-up is 120 seconds;
healthy measurement is 300 seconds. A backlog over 500 ms or any failed request
stops capture. During this campaign SDK batching is temporarily set to 200 ms;
the overhead pair uses the original deployed batching cadence.

The split reserves one whole healthy run for training, one fault run for
validation and two fault runs for test. Before any held-out fault, both native
and independent channels must supply at least three complete five-second healthy
windows per service with at least 20 requests each. Each channel separately fits
the candidate latency limit of twice its training-window median p95; the error
limit remains 5%, persistence two windows. The channels have different duration
boundaries, so their fitted latency values need not match. The native start must
fit the independent request with 2 ms tolerance; post-response SDK completion
skew is retained rather than assumed to be zero.

All three trials use the bounded outgoing productcatalog delay: 100 ms, jitter
10 ms, 30 seconds, with 120 seconds healthy measurement before injection and
at least 120 seconds after confirmed recovery. The original pilot's health,
monitoring, memory, ownership, recovery-finalizer and cleanup guards remain in
force. Caller latency must show the declared effect and recovery, with at least
20 eligible calls in each phase. Controller events and polling observations are
separate timing evidence.

A live observer attempts independent closure before each next five-second
cutoff. Late or incomplete frames remain unscored. Prospective decisions retain
their actual emission times and are evaluated against the separately calibrated
independent outcome channel. Retrospective label agreement is reported separately
and is never described as advance warning. Fault targets/timestamps are not
predictor features. Negative findings and unknown outcomes remain in the report.

The owner performs automated technical checks; the campaign does not record or
substitute for Merul, Mithil, Param or Komalika's personal acceptance. Temporary
proxies, ports, batching and templates are restored after the campaign, including
failed attempts. Raw captures stay under ignored `outputs/validation/`.

A reserved-run attempt that aborts is retained with its actual failed receipt
and never relabeled as a successful repeat. A retry can use `--reuse-healthy`
only with an already passed healthy archive and clean restoration. The runner
reconciles that archive again from raw traces and independent records, copies
its original timestamped observations, reserves fresh fault IDs and verifies
that both channels' threshold values, sample counts and training hashes stay
unchanged. The new split and freeze are recorded before the retry's faults.
Failed reserved-run data is not added to calibration.

The first reserved validation exposed an outcome-scoring limitation: the health
rule calls a first breach `unknown` while awaiting persistence, and the original
evaluator censors every intermediate unknown. Thus a complete first breach can
make the later confirmed latency onset unscorable. Original evaluations are
retained unchanged. `scripts/evaluate_confirmed_cct10.py` adds a separately
versioned analysis that continues through a pending breach only when both the
current and preceding windows have complete, adequate measurements. Genuine
data gaps still censor. Onset stays at the second confirming breach; predictions,
eligibility, thresholds and original timestamps remain unchanged.

The supplementary plan and implementation hashes were fixed before the final
trial. The plan was first written after the preceding test's injection, so only
`cct-probe-cct10-test-20261128c-02` is held out for this supplementary analysis;
the first two trials are exploratory for it. Both originally reserved test runs
remain test runs under the original conservative evaluator. The script checks
the plan's times and implementation hashes, reproduces the original scores and
writes separate results. Do not combine the two outcome policies in one score.

## Remote collector retry, November 28

The shared-PC attempt `cct-validation-20261128-near01` stopped during the
healthy baseline, before injection. It produced zero verified live frames.
First trace queries started a median 11.45 seconds after HTTP completion;
individual queries took a median 87 ms over the remote route. Counter/log
snapshots also failed closure. The failed archive is retained and excluded
from calibration and forecast scores; its [receipt](evidence/CCT-10-remote-observer-abort-20261128.json)
confirms clean restoration.

The retry uses sixteen bounded trace-query workers instead of six, and reads
the ten services' independent counters concurrently. Each counter retains its
own start and receipt time, with the log sequence and event counts copied under
one lock. All existing closure checks, frame deadlines and query schedules
remain in force. A new pre-injection gate requires three verified baseline
frames. The frozen plan now also hashes the reference collector, reconciliation,
pilot and workload sources. These are collection changes; the 0.8 near-limit
rule, thirty-second horizon, healthy thresholds and observed-pending-v2 outcome
policy are unchanged. New reserved IDs keep this retry separate from the failed
attempt.

The second remote attempt, `cct-validation-20261128-near02`, stopped during
reference installation after adservice's template changed outside the session.
Kubernetes permissions were revoked during cleanup. No workload or fault was
started. Its [failed receipt](evidence/CCT-10-access-interruption-20261128.json)
records the interruption separately; it provides no forecast evaluation.
Recovery must use the saved original templates and ownership checks. Do not
start another campaign until cleanup has completed and exclusive experiment
access is restored.

A later remote campaign, `cct-validation-20261128-near03`, completed one fresh
validation trial with verified independent coverage, 36 timely decisions and
catalog RPC medians of 0.278 → 105.424 → 0.279 ms. Its first test stopped during
warm-up after a read timed out, before injection. The valid validation result
has no scorable new impacts at its observed cutoffs; its F1 is therefore
undefined, not evidence of successful advance warning. The
[partial receipt](evidence/CCT-10-near03-partial-20261128.json) keeps the two
runs separate.

`cct-validation-20261128-near04` stopped during the fault because the workload
fell behind its fixed arrival schedule. The configured fault was removed and
original settings restored. Its [failure receipt](evidence/CCT-10-near04-failed-20261128.json)
is excluded from all scores. `near05` stopped even earlier because the training
split validator requires a nonempty validation partition; it started no
workload or fault and [restored cleanly](evidence/CCT-10-near05-setup-stop-20261128.json).

The test-only retry option retains the passed `near03` validation run by name
and evaluation hash in a new frozen plan, checks that both channels' training
observations and limits are unchanged, and verifies that forecast, health and
scoring source hashes match. It reserves two fresh test IDs. The prior
validation stays a separate result; it is not silently rescored under the new
split digest. The two new tests use the unchanged 0.8 candidate, all five
baselines and the same observed-pending-v2 outcome policy.

`near06` used that split correctly but its first test exceeded the fixed
arrival-schedule lag during the injected delay; the [failed receipt](evidence/CCT-10-near06-failed-20261128.json)
records zero failed HTTP requests, fault cleanup and exclusion from scoring.
For the next retry the load generator has 24 worker slots instead of 12 while
keeping the same five-journey/second schedule, 2.8-second launch burst, warm-up,
fault and recovery times, and 500 ms lag abort. This is a workload-capacity
change, fixed before the new test IDs; healthy calibration still comes from the
original 12-worker capture. It may change resource contention, so the new test
results should be interpreted with that limitation. The forecast rule, five
baselines, labels and outcome policy are not tuned on the failed test.

`near07` produced one valid fresh test, `cct-probe-cct10-test-20261128j-01`:
50 timely decisions, full independent capture coverage, and a measured catalog
latency change of 0.274 → 105.2155 → 0.283 ms. Under the frozen 30-second
observed-pending-v2 outcome policy, three cutoffs contained scorable new impacts
(nine service-onset instances). The near-limit candidate had 0 true positives,
3 false positives and 9 false negatives; each of the five baselines had 0 true
positives, 0 false positives and 9 false negatives. All six scored F1 0.0.
The second `near07` test failed during warm-up on a Kubernetes transport
timeout, before fault injection. The [partial receipt](evidence/CCT-10-near07-partial-20261128.json)
separates the valid result from that failure and confirms clean restoration.

`near08` reserved one replacement test with the same forecast, health, scoring,
reference-coverage and workload source hashes, plus a single retry for read-only
Kubernetes GETs. The fault and automatic recovery occurred, but 24 of 5,454
workload traces were absent from the saved trace archive. Independent coverage
therefore failed. Its [receipt](evidence/CCT-10-near08-failed-20261128.json)
excludes that test from all forecast scores and confirms clean restoration.
The separately retained `near03` validation, valid `near07` test and failed
`near08` replacement must not be pooled into one passed campaign.
