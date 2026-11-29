# Packet-loss validation

This follow-up uses a different mechanism from the catalog and shipping delay
trials: 10% outgoing packet loss on one catalog pod for 30 seconds. A fixed
owner-only admission exception exists only for the session. The original policy,
application templates and Service ports must be restored exactly.

The runner reserves two held-out run IDs before cluster changes. It reconciles
the original healthy training capture, keeps the same thresholds and near-limit
rule (0.8), and uses the same ten services, 30-second horizon and
`observed-pending-v2` scoring policy. All five baselines remain unchanged.
No parameter is selected from either new test's outcome.

The existing balanced workload, independent untraced Envoy observer and four
Jaeger observations per request are retained. The bounded worker allowance is
32; arrivals remain five journeys per second after the gradual 120-second
warm-up. Each trial measures 120 seconds healthy, 30 seconds of packet loss and
at least 120 seconds after observed recovery. A shopping error, pod identity or
health change, monitoring loss or insufficient node headroom stops the trial.
The controller has a 30-second recovery duration and an independent 45-second
cleanup watchdog.

Effect is evaluated on caller RPC p95 because retransmissions can affect a tail
without moving the median. Before execution the gate requires at least twenty
calls wholly within each phase, active p95 at least the greater of twice healthy
p95 or healthy p95 plus 50 ms, and recovered p95 no greater than the larger of
three times healthy p95 or healthy p95 plus 10 ms. This is a mechanism-specific
effect gate; forecast scoring and health thresholds do not change. Negative
attempts remain separate and are never silently replaced or pooled.

The runner requires full independent post-run trace reconciliation. It saves
prospective predictions before outcomes, raw and independently labeled windows,
all six evaluations, controller observations, admission tests and restoration
receipts. A run is not accepted from its fault request alone. A negative F1 can
be a valid experimental result; failed capture or restoration cannot.

```sh
source .local/env
python3 scripts/packet_loss_trial.py \
  --session-id cct-loss-UNIQUE \
  --campaign 20261129a \
  --training outputs/validation/cct-validation-20261128-04/runs/cct-probe-cct10-train-20261128b-01
```

Use an existing, successfully restored healthy training directory from the host.
The example campaign suffix is an identifier, not a claim that it was run.
Source and plan hashes identify each actual measured result. Private raw
captures stay outside Git; public receipts contain aggregate results and hashes.

Network loss and bounded durations follow the official
[Chaos Mesh NetworkChaos API](https://chaos-mesh.org/docs/simulate-network-chaos-on-kubernetes/).

For a saved restored campaign, `scripts/verify_loss_capture.py CAMPAIGN OUTPUT --training HEALTHY_RUN` independently rebuilds request pairing, observed health values, labels and all six evaluations. Offline reconciliation produces a new review time; the checker preserves the original recorded availability and verifies that it follows source closure. It does not backdate new review metadata or replace the captured prediction times.
