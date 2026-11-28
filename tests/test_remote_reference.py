import io
import json
import tempfile
import threading
import unittest
from unittest.mock import patch

from observability.coverage import closed_counters
from observability.reference import PORTS
from observability.reference_control import ReferenceSession


class RemoteReferenceTests(unittest.TestCase):
    def test_remote_reads_overlap_and_do_not_hide_missing_logs(self):
        barrier = threading.Barrier(len(PORTS), timeout=3)
        counters = {'http.cct_reference.downstream_rq_total': 2,
                    'http.cct_reference.downstream_rq_completed': 2,
                    'http.cct_reference.downstream_rq_active': 0,
                    'filesystem.write_failed': 0, 'filesystem.reopen_failed': 0,
                    'filesystem.write_total_buffered': 0}

        def reply(url, timeout):
            self.assertEqual(timeout, 3)
            barrier.wait()
            return io.StringIO(json.dumps({'stats': [dict(name=k, value=v)
                                                     for k, v in counters.items()]}))

        with tempfile.TemporaryDirectory() as root:
            reference = ReferenceSession(root, 'test', 'pinned-image')
            reference.admin = {s: 'http://'+s for s in PORTS}
            reference.pods = {s: {'uid_sha256': s} for s in PORTS}
            reference.log_counts = {s: 4 for s in PORTS}
            reference.event_counts = {s: {'DownstreamStart': 2, 'DownstreamEnd': 2} for s in PORTS}
            with patch('observability.reference_control.request.urlopen', side_effect=reply):
                snapshot = reference.counters()
            closed_counters(snapshot, snapshot)
            for row in snapshot.values():
                self.assertLessEqual(row['started_ms'], row['seen_ms'])
            reference.event_counts['frontend']['DownstreamEnd'] = 1
            reference.log_counts['frontend'] = 3
            with patch('observability.reference_control.request.urlopen', side_effect=reply):
                incomplete = reference.counters()
            with self.assertRaisesRegex(ValueError, 'logs differ'):
                closed_counters(snapshot, incomplete)
            self.assertEqual(snapshot['frontend']['received_events']['DownstreamEnd'], 2)


if __name__ == '__main__':
    unittest.main()
