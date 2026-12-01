import copy
import unittest
from unittest.mock import patch

from analytics.health import fit
from analytics.timing import project,specification,add_forecasts
from analytics.timing_evaluate import evaluate_timed
from ingestion.contract import digest


class TimingTests(unittest.TestCase):
    def setUp(self):
        self.split={'train':['train'],'validation':['validation'],'test':['test']}
        def row(run,end,p95):
            return dict(run_id=run,service='frontend',start_ms=end-5000,end_ms=end,available_ms=end,
                requests=30,errors=0,p95_ms=p95,complete=True,ready=True,restart_delta=0)
        self.training=[row('train',end,10.) for end in (5000,10000,15000)]
        self.rows=[row('test',end,6.+.4*(end/1000)) for end in range(5000,65001,5000)]
        self.cal=fit(self.training,self.split,{'train':[0,15000]})
        self.model=specification(self.cal,3,.5)
        self.base={'schema_version':'1.0','run_id':'test','synthetic':True,'cutoff_ms':15000,
            'emitted_at_ms':15001,'calibration_sha256':digest(self.cal),'services':['frontend'],
            'eligible':['frontend'],'already_affected':[],'roots':{},'forecasts':[]}

    def test_strict_breach_and_persistence_define_eta(self):
        result=project(self.rows,'test','frontend',15000,self.cal,self.model)
        self.assertEqual(result['eta_ms'],30000)
        self.assertEqual(result['projected_confirmed_onset_ms'],45000)

    def test_future_and_late_revisions_cannot_change_projection(self):
        expected=project(self.rows,'test','frontend',15000,self.cal,self.model)
        altered=[dict(r,p95_ms=999) if r['end_ms']>15000 else r for r in self.rows]
        late=dict(self.rows[2],p95_ms=999,available_ms=16000)
        self.assertEqual(project(altered+[late],'test','frontend',15000,self.cal,self.model),expected)

    def test_incomplete_and_nonrising_history_abstain(self):
        missing=[dict(r,complete=False) if r['end_ms']==10000 else r for r in self.rows]
        self.assertIsNone(project(missing,'test','frontend',15000,self.cal,self.model))
        flat=[dict(r,p95_ms=12.) for r in self.rows]
        self.assertIsNone(project(flat,'test','frontend',15000,self.cal,self.model))

    def test_changed_calibration_cannot_reuse_model(self):
        cal=dict(self.cal,error_limit=.1)
        with self.assertRaisesRegex(ValueError,'calibration differs'):
            project(self.rows,'test','frontend',15000,cal,self.model)

    def test_timing_error_and_actual_emission_are_separate(self):
        with patch('analytics.timing.time.time_ns',return_value=15100000000):
            p=add_forecasts(self.base,self.rows,self.cal,self.model,(30000,))
        self.assertEqual(p['emitted_at_ms'],15100)
        self.assertEqual(self.base['forecasts'],[])
        scored=evaluate_timed(p,self.rows,self.cal,'synthetic independently specified outcomes')
        value=scored['forecasts'][0]
        self.assertEqual((value['tp'],value['fp'],value['fn']),(1,0,0))
        self.assertEqual(value['time_to_impact_mae_ms'],0)
        self.assertEqual(value['signed_warning_ms'],{'frontend':29900})

    def test_no_estimate_for_unknown_or_affected_service(self):
        p=dict(self.base,eligible=[],already_affected=['frontend'])
        result=add_forecasts(p,self.rows,self.cal,self.model,(30000,))
        self.assertEqual(result['forecasts'][0]['estimated_time_to_impact_ms'],{})

    def test_invalid_or_censored_eta_is_not_scored_as_correct(self):
        p=add_forecasts(self.base,self.rows,self.cal,self.model,(30000,))
        gap=[r for r in self.rows if r['end_ms']!=25000]
        value=evaluate_timed(p,gap,self.cal,'synthetic gap')['forecasts'][0]
        self.assertEqual(value['scored_timing_pairs'],0)
        self.assertIsNone(value['time_to_impact_mae_ms'])
        broken=copy.deepcopy(p);broken['forecasts'][0]['estimated_time_to_impact_ms']['frontend']=30001
        with self.assertRaisesRegex(ValueError,'outside forecast horizon'):
            evaluate_timed(broken,self.rows,self.cal,'synthetic fixture')
