# Technical validation completion — November 29, 2026

The two experiments left open in the November 28 submission have now been run:
a second failure mechanism and continuous application telemetry/feature
publication. Their engineering acceptance checks passed. Forecast usefulness
remains a weak empirical result, not an assumption of project completion.
The original submission tags, three-slide presentation and nine-page report
retain their dated November 28 results. The [technical addendum](submission/Cloud-Chaos-Twin-Technical-Addendum.pdf)
records this later work.

## Live processing

A bounded shared-Collector capture reconciled all **168 Kafka messages** with
**8,355 spans, 772 metrics and 944 selected logs**, including **24 commits during
active shopping**. A clean checkpoint restart preserved every committed file.
A separate read recomputed all 10,071 physical content hashes and reproduced
267 service windows and 325 dependency-edge windows.

Event-to-Parquet p95 was **13.297 s for traces**, **9.331 s for metrics** and
**20.186 s for selected logs**. First observed feature publication p95 was
**9.567 s for services** and **9.621 s for edges**, measured after window end.
These are revisable observations; completeness and health are not fabricated.

[Full measurement and definitions](LIVE_PIPELINE_VALIDATION.md) ·
[Receipt, implementation hashes and negative attempts](evidence/CCT-live-application-pipeline-20261129.json)

## Packet loss

Both reserved tests used a fixed 10% outgoing packet-loss configuration on one
catalog pod for 30 seconds, the same original healthy training observations,
unchanged health thresholds and forecasting code, a 30-second horizon and
`observed-pending-v2`. Caller p95 provides the predeclared effect/recovery gate.
Independent trace coverage, automatic recovery and exact restoration passed.

| Held-out run | Independently reconciled calls | Complete service windows | Caller p95 healthy → loss → recovered |
| --- | ---: | ---: | --- |
| `cct-probe-loss-20261129a-01` | 65,196 | 540 | 0.772 → 188.298 → 0.677 ms |
| `cct-probe-loss-20261129a-02` | 64,836 | 530 | 0.648 → 108.513 → 0.697 ms |

| Run | Near-limit TP / FP / FN | Micro F1 | Scorable / eligible | Matched warning leads |
| --- | --- | ---: | --- | --- |
| `cct-probe-loss-20261129a-01` | 1 / 11 / 21 | 0.058824 | 435 / 504 | 21.296 s |
| `cct-probe-loss-20261129a-02` | 0 / 1 / 14 | 0.000000 | 441 / 506 | None |

All five baselines and exact per-method counts, mean-cutoff F1, coverage and signed lead times are retained in the [verified six-method receipt](evidence/CCT-packet-loss-validation-20261129.json). Counts are service/cutoff pairs with overlapping horizons. Full input reconciliation is separate from scorable future-outcome coverage.

In `cct-probe-loss-20261129a-01`, a `adservice` warning arrived 21.296 s before independent confirmed onset. It also preceded the fault request by 12.081 s, so the match does not establish that the injected fault caused the warning.

Two failed live attempts and a packet-loss attempt rejected by the unchanged
2 ms timing guard remain separate. The latter has a single failed enclosure
among 65,124 otherwise identity-matched calls. Four concurrent workload
operations support a transient backward wall-clock step of about 5.26 ms;
its host cause is unconfirmed. It contributes no forecast scores. No guard or
score was relaxed to accept the new tests.

[Packet-loss protocol](PACKET_LOSS_VALIDATION.md) ·
[Excluded attempt and diagnostic hashes](evidence/CCT-packet-loss-excluded-20261129.json)

## Reproduction and evidence

The immutable follow-up snapshot is `technical-completion-2026-11-29`.
Public offline checks need Git and Python 3.9+:

```sh
git clone --branch technical-completion-2026-11-29 https://github.com/maitreya-v/cloud-chaos-twin.git
cd cloud-chaos-twin
python3 -m cct check
python3 -m unittest discover -s tests
python3 -m analytics.saved_run
diff -ru docs/demo outputs/cct11-demo
python3 scripts/audit_30s.py --output outputs/forecast-audit
```

The private packet contains the measured raw captures, original healthy
calibration input, predictions, independent labels, Parquet, checkpoints,
source snapshots and per-file checksums. It excludes kubeconfigs, the `.local`
directory and operator credentials. Verify every checksum before use. Extract
the packet beside a checkout of the follow-up tag:

```sh
python3 scripts/verify_technical_packet.py CCT-technical-completion-20261129.zip
python3 -m zipfile -e CCT-technical-completion-20261129.zip cct-evidence
python3 scripts/verify_loss_capture.py \
  cct-evidence/loss/cct-loss-20261129-02 \
  loss-reproduction.json \
  --training cct-evidence/training/cct-validation-20261128-04/runs/cct-probe-cct10-train-20261128b-01
python3 -m venv .venv
.venv/bin/python -m pip install -r processing/requirements-verify.txt
.venv/bin/python scripts/verify_live_capture.py \
  cct-evidence/live/cct-probe-live-20261129-03
```

These checks need no running cluster. Actual new captures need the owner
runtime and credentials described in the component guides. The PDF addendum is
rebuilt with the pinned submission dependencies and
`python3 docs/submission/build_technical_addendum.py`.

Private packet: `CCT-technical-completion-20261129.zip` · 188,392,985 bytes · 2,860 verified checksum entries.

SHA-256: `d8b1174719e1c16bda61eeae081d2effe2859796009c35a32f4ead1e04e4c71b`

## Scope of completion

The accepted prototype has a pinned shared testbed, verified shopping telemetry,
recorded and bounded live processing, real dependency graphs, training-only
health calibration, repeated controlled faults/recovery, independently scored
forecasts and a reproducible saved-run demonstration. The follow-up validates
two failure mechanisms on one host. It does not establish generalized warning
accuracy, maximum throughput, arbitrary crash recovery, a calibrated simulator
or Kafka/Spark-delivered warning lead time. The measured forecasts still use
the independently verified direct-query path.

The final restoration receipt checks exact application templates, replica
counts, Service ports, Collector settings and admission policy; eleven healthy
single-container app pods; no remaining fault/probe/reference configuration;
both monitoring targets; private HTTPS; and retained permanent teammate access.
Personal sign-off, timed rehearsal and Brightspace submission are human steps.
