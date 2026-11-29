import json
from types import SimpleNamespace
import unittest
from ingestion.contract import TOPICS,envelope
from observability.export_sample import sample
from processing.live import parse_live
from processing.live_features import build_features
from scripts.verify_live_capture import content_matches


class LivePipelineTests(unittest.TestCase):
    def row(self,value,signal='traces'):
        return SimpleNamespace(value=json.dumps(value),topic=TOPICS[signal],partition=1,offset=2,broker_ms=2000000000000)

    def test_raw_collector_otlp_preserves_events_and_actual_processing_availability(self):
        rows=list(parse_live(self.row(sample()['traces']),'fixture-checkout',2000000000010))
        self.assertEqual(len(rows),19)
        self.assertTrue(all(table=='spans' and r['synthetic'] is False and r['source_observed_ns'] is None for table,r in rows))
        self.assertTrue(all(r['available_ms']>=2000000000010 and r['kafka_offset']==2 and r['kafka_partition']==1 for _,r in rows))
        self.assertTrue(all(r['event_ns']==r['end_ns'] for _,r in rows))

    def test_declared_replay_or_wrong_run_cannot_be_labeled_live(self):
        for synthetic,run in ((True,'fixture-checkout'),(False,'other')):
            with self.subTest(synthetic=synthetic,run=run):
                value=envelope(run,'traces',sample()['traces'],synthetic)
                with self.assertRaisesRegex(ValueError,'provenance mismatch'):
                    list(parse_live(self.row(value),'fixture-checkout',2000000000010))

    def test_unknown_topic_is_rejected(self):
        row=self.row(sample()['traces']);row.topic='unregistered'
        with self.assertRaisesRegex(ValueError,'Unsupported'):list(parse_live(row,'fixture-checkout',2000000000010))

    def test_late_server_parent_revises_edges_without_certifying_health(self):
        def span(ident,service,kind,parent=None,end=1000000000):
            return dict(run_id='live',synthetic=False,trace_id='trace',span_id=ident,
                        parent_span_id=parent,service=service,kind=kind,event_ns=end,
                        duration_ms=2.,error=False,available_ms=6000)
        root=span('root','frontend','SERVER')
        client=span('client','frontend','CLIENT','root')
        child=span('child','catalog','SERVER','client')
        partial=build_features([child],6000)
        self.assertEqual(partial['edge_windows'],[])
        complete=build_features([child,root,client],6000)
        self.assertEqual([(r['source'],r['target']) for r in complete['edge_windows']],[('frontend','catalog')])
        self.assertTrue(all(r['complete'] is False and r['ready'] is None for r in complete['service_windows']))

    def test_unavailable_spans_cannot_enter_features(self):
        with self.assertRaisesRegex(ValueError,'not yet available'):
            build_features([{'available_ms':6001}],6000)

    def test_open_window_is_not_published(self):
        row=dict(run_id='live',synthetic=False,trace_id='trace',span_id='span',parent_span_id=None,
                 service='frontend',kind='SERVER',event_ns=5000000000,duration_ms=1.,error=False,available_ms=5000)
        self.assertEqual(build_features([row],9999)['service_windows'],[])
        self.assertEqual(build_features([row],10000)['service_windows'][0]['end_ms'],10000)

    def test_persisted_values_are_checked_instead_of_trusting_hash_column(self):
        _,row=next(parse_live(self.row(sample()['traces']),'fixture-checkout',2000000000010))
        self.assertTrue(content_matches(row))
        row['duration_ms']+=1
        self.assertFalse(content_matches(row))
