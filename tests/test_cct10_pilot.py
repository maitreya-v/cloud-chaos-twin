import copy
import gzip
import io
import importlib.util
import json
import tempfile
import unittest
from pathlib import Path
import subprocess
from unittest.mock import patch


spec = importlib.util.spec_from_file_location("pilot", Path(__file__).resolve().parents[1]/"scripts/cct10_pilot.py")
pilot = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pilot)
summary_spec = importlib.util.spec_from_file_location("pilot_summary",Path(__file__).resolve().parents[1]/"scripts/summarize_cct10_pilot.py")
summary = importlib.util.module_from_spec(summary_spec)
summary_spec.loader.exec_module(summary)


class PilotSafetyTests(unittest.TestCase):
    def test_effect_check_reads_the_requested_target(self):
        from scripts.validate_cct10 import phase_latency
        with tempfile.TemporaryDirectory() as root:
            directory = Path(root)
            receipt = {'measurement_interval_utc': ['1970-01-01T00:00:00Z', '1970-01-01T00:01:30Z'],
                       'fault': {'request_started_ms': 20000, 'injected_observed_ms': 20000,
                                 'recovered_observed_ms': 50000}}
            (directory/'receipt.json').write_text(json.dumps(receipt))
            with gzip.open(directory/'traces.jsonl.gz', 'wt') as out:
                for target in ('productcatalogservice', 'shippingservice'):
                    for start in (1, 21, 61):
                        for index in range(20):
                            stamp = (start+index/10)*1000000
                            delay = 100000 if target == 'shippingservice' and start == 21 else 200
                            trace = {'processes': {'caller': {'serviceName': 'frontend'},
                                                   'server': {'serviceName': target}}, 'spans': [
                                {'spanID': 'caller', 'processID': 'caller', 'startTime': stamp,
                                 'duration': delay, 'tags': [{'key': 'span.kind', 'value': 'client'}]},
                                {'spanID': 'server', 'processID': 'server',
                                 'tags': [{'key': 'span.kind', 'value': 'server'}],
                                 'references': [{'refType': 'CHILD_OF', 'spanID': 'caller'}]}]}
                            out.write(json.dumps({'trace': trace})+'\n')
            self.assertFalse(phase_latency(directory)['effect_and_recovery_passed'])
            shipping = phase_latency(directory, 'shippingservice')
            self.assertTrue(shipping['effect_and_recovery_passed'])
            self.assertEqual(shipping['injection_observed'], {'n': 20, 'median_ms': 100.0})

    def test_second_target_preserves_bounded_fault_and_ownership(self):
        catalog = pilot.fault_manifest("our-run")
        shipping = pilot.fault_manifest("our-run", "shippingservice")
        self.assertEqual(shipping['metadata']['name'], 'cct-shipping-delay')
        self.assertEqual(shipping['metadata']['annotations'], {'cct.run_id': 'our-run'})
        self.assertEqual(shipping['spec']['selector'],
                         {'namespaces': ['cct-app'], 'labelSelectors': {'app': 'shippingservice'}})
        for key in ('action', 'mode', 'direction', 'delay', 'duration'):
            self.assertEqual(shipping['spec'][key], catalog['spec'][key])
        with self.assertRaisesRegex(ValueError, 'Unsupported fault target'):
            pilot.fault_manifest('our-run', 'redis-cart')
        with patch.object(pilot, 'kube') as mutate:
            with self.assertRaisesRegex(ValueError, 'Unsupported fault target'):
                pilot.run_protocol('our-run', target_service='redis-cart')
            mutate.assert_not_called()

    def test_streams_survive_beyond_the_short_read_timeout(self):
        args = pilot.stream_command(["logs","-f","test"])
        self.assertEqual([a for a in args if a.startswith("--request-timeout=")],
                         ["--request-timeout=0"])
        self.assertIn("--request-timeout=4s",pilot.KUBE)

    def test_monitor_read_recovers_one_timeout_but_not_two(self):
        with patch.object(pilot.request, 'urlopen', side_effect=[TimeoutError('transient'),
                io.StringIO('{"status":"success"}')]) as read:
            self.assertEqual(pilot.http('http://localhost', '/api'), {'status': 'success'})
            self.assertEqual(read.call_count, 2)
        with patch.object(pilot.request, 'urlopen', side_effect=TimeoutError('unavailable')) as read:
            with self.assertRaises(TimeoutError):
                pilot.http('http://localhost', '/api')
            self.assertEqual(read.call_count, 2)

    def test_kubernetes_read_retries_one_timeout_but_mutation_does_not(self):
        failed = subprocess.CompletedProcess([], 1, '', 'Unable to connect: context deadline exceeded')
        passed = subprocess.CompletedProcess([], 0, '{"items": []}', '')
        with patch.object(pilot.subprocess, 'run', side_effect=[failed, passed]) as call:
            self.assertEqual(pilot.kjson(['get', 'pods', '-o', 'json']), {'items': []})
            self.assertEqual(call.call_count, 2)
        with patch.object(pilot.subprocess, 'run', side_effect=[failed, passed]) as call:
            with self.assertRaisesRegex(RuntimeError, 'context deadline exceeded'):
                pilot.kube(['patch', 'deployment', 'frontend'])
            self.assertEqual(call.call_count, 1)

    def test_repeated_poll_is_not_a_second_failed_scrape(self):
        previous = {}
        rows = [{"labels":{"job":job},"health":"up","lastScrape":"one"}
                for job in ("cct-service","cct-collector")]
        self.assertFalse(pilot.target_failures(rows,previous))
        rows[0].update(health="down",lastScrape="two")
        self.assertFalse(pilot.target_failures(rows,previous))
        self.assertFalse(pilot.target_failures(rows,previous))
        rows[0]["lastScrape"] = "three"
        self.assertTrue(pilot.target_failures(rows,previous))
        rows[0].update(health="up",lastScrape="four")
        self.assertFalse(pilot.target_failures(rows,previous))

    def test_missing_target_is_a_stop_condition(self):
        with self.assertRaises(RuntimeError):
            pilot.target_failures([], {})

    def test_cleanup_refuses_another_runs_fault(self):
        obj = {"metadata":{"annotations":{"cct.run_id":"another-run"}}}
        with patch.object(pilot,"kjson",return_value=obj), patch.object(pilot,"kube") as mutate:
            with self.assertRaisesRegex(RuntimeError,"another run"):
                pilot.owned_delete("networkchaos",pilot.FAULT,"our-run")
            mutate.assert_not_called()

    def test_cleanup_preserves_controller_finalizers(self):
        obj = {"metadata":{"annotations":{"cct.run_id":"our-run"},"finalizers":["controller"]}}
        with patch.object(pilot,"kjson",return_value=obj), patch.object(pilot,"kube") as mutate:
            pilot.owned_delete("networkchaos",pilot.FAULT,"our-run")
            self.assertEqual(mutate.call_args.args[0],
                             ["-n","cct-app","delete","networkchaos",pilot.FAULT,"--wait=false"])

    def test_workload_is_unprivileged_and_has_no_application_label(self):
        _, pod = pilot.manifests("cct-probe-check")
        self.assertNotIn("app",pod["metadata"]["labels"])
        self.assertFalse(pod["spec"]["automountServiceAccountToken"])
        self.assertEqual(pod["spec"]["activeDeadlineSeconds"],700)

    def test_redirect_roots_are_checked_separately(self):
        from observability.fixture import fixture
        first = fixture("cart",1)
        root = first["spans"][0]
        root["references"] = [{"refType":"CHILD_OF","traceID":first["traceID"],"spanID":"remote"}]
        second = copy.deepcopy(first["spans"])
        mapping = {s["spanID"]:format(int(s["spanID"],16)+100,"016x") for s in second}
        for s in second:
            s["spanID"] = mapping[s["spanID"]]
            for r in s.get("references",[]):
                r["spanID"] = mapping.get(r["spanID"],r["spanID"])
        first["spans"] += second
        components = list(summary.root_components(first,"remote"))
        self.assertEqual(len(components),2)
        for _, component in components:
            result = pilot.lineage.inspect_trace(component,first["traceID"],"remote")
            self.assertTrue(pilot.lineage.coverage("cart",result)["passes_declared_path"])

    def test_empty_latency_samples_stay_unknown(self):
        self.assertEqual(summary.stats([]),{"n":0,"median_ms":None,"p95_ms":None})


if __name__ == "__main__":
    unittest.main()
