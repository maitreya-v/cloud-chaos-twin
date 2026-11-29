# Fault experiments · Komalika

The pinned Chaos Mesh 2.8.8 stack passed the isolated canary and three recorded
catalog-delay trials, including effect, automatic recovery and cleanup. See the
[measured results](../docs/CCT-10_STATUS.md) and [setup record](../docs/CCT-07_CHAOS_SETUP.md).

The bounded runner also supports `--target-service shippingservice`. This
selects only the shipping pod and uses its own `cct-shipping-delay` resource.
The single-pod, outgoing 100 ms delay, 10 ms jitter, 30-second duration and all
abort/ownership/recovery checks are unchanged. The updated admission manifest
adds only this exact name/selector pair. Its live trial remains pending; a
manifest and passing offline tests do not establish a measured result.

With owner-authorized access, the wrapper temporarily adds the reviewed shipping
rule, checks two permitted and thirteen forbidden manifests using server dry
runs, executes the trial and restores the original admission policy:

```sh
python3 scripts/shipping_trial.py --run-id cct-probe-shipping-UNIQUE
```

Replace `UNIQUE` with a fresh lowercase DNS suffix. Run only after other
experiments have restored the cluster. The runner records the target and actual
fault interval in the receipt and checks caller RPC effect/recovery from the
captured traces. Evidence is retained under `outputs/shipping/`. This additional
target trial does not supply independently verified forecasting labels.

`network-delay.example.yaml` remains the catalog starting template. Never infer
an observed fault effect from the configured delay alone.

Confirm Chaos Mesh permissions, container runtime/socket settings, target labels, and healthy workload first. The selector must match only the intended testbed pod. Inspect which traffic the chosen NetworkChaos settings affect and record that mechanism. Tune severity during the pilot rather than assuming 100 ms produces a cascade.

The experiment runner should record requested and actual timestamps separately, monitor the fault status, clean up on failure/interruption, and wait for recovery. Start with one fault at a time. Preserve no-impact and invalid runs with reasons.

Reference: [Network faults](https://chaos-mesh.org/docs/simulate-network-chaos-on-kubernetes/).
