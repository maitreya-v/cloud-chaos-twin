import copy
import unittest

from ingestion.contract import TOPICS
from observability.signals import APP_COMPONENTS
from processing.live_benchmark import distribution, gauge_envelopes, verify_records
from processing.normalize import normalize


class LiveBenchmarkTests(unittest.TestCase):
    def pods(self):
        return [dict(metadata=dict(uid=s, labels={'app': s}), status=dict(
            conditions=[dict(type='Ready', status='True')],
            containerStatuses=[dict(restartCount=0)])) for s in sorted(APP_COMPONENTS)]

    def test_actual_gauges_preserve_observation_and_unknowns_fail(self):
        pods = self.pods()
        pods[0]['status']['conditions'][0]['status'] = 'False'
        pods[0]['status']['containerStatuses'][0]['restartCount'] = 3
        stamp = 1800000000000000000
        messages = gauge_envelopes(pods, stamp, 'live-test')
        rows = [r for e in messages for _, r in normalize(e, stamp//1000000+10, TOPICS['metrics'])]
        self.assertEqual(len(rows), 22)
        self.assertTrue(all(not r['synthetic'] and r['event_ns'] == stamp for r in rows))
        first = {r['metric']: r['value'] for r in rows if r['service'] == pods[0]['metadata']['labels']['app']}
        self.assertEqual(first, {'cct.pod.ready': 0, 'cct.pod.restarts': 3})
        pods[0]['status']['conditions'] = []
        with self.assertRaisesRegex(ValueError, 'Missing readiness'):
            gauge_envelopes(pods, stamp, 'live-test')

    def test_missing_and_duplicate_pods_cannot_be_complete(self):
        pods = self.pods()
        for bad in (pods[:-1], pods+[copy.deepcopy(pods[0])]):
            with self.assertRaisesRegex(ValueError, 'exactly one pod'):
                gauge_envelopes(bad, 1800000000000000000, 'live-test')

    def test_reconciliation_rejects_lost_changed_and_repeated_data(self):
        messages = gauge_envelopes(self.pods(), 1800000000000000000, 'live-test')
        rows = [r for e in messages for _, r in normalize(e, 1800000000001, TOPICS['metrics'])]
        expected = {r['identity']: r['content_hash'] for r in rows}
        verify_records(expected, rows)
        for bad in (rows[:-1], rows+rows[:1], [dict(rows[0], value=42)]+rows[1:]):
            with self.assertRaises(ValueError):
                verify_records(expected, bad)

    def test_delay_distribution_preserves_signed_clock_evidence(self):
        self.assertEqual(distribution([-2, 1, 4, 9]),
                         dict(n=4, min_ms=-2, median_ms=2.5, p95_ms=9, max_ms=9))
        self.assertIsNone(distribution([])['p95_ms'])
