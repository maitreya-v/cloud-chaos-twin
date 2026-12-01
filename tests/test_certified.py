import copy
import unittest
from processing.certified import make_certificate,certify
from ingestion.contract import digest


class CertifiedInputTests(unittest.TestCase):
    def setUp(self):
        self.run='trial';self.capture='capture';trace='1'*32
        def span(ident,service,kind,parent,start,end):
            return dict(run_id=self.capture,synthetic=False,trace_id=trace,span_id=ident*16,
                service=service,kind=kind,parent_span_id=parent,operation='rpc',start_ns=start,
                end_ns=end,event_ns=end,duration_ms=(end-start)/1000000,error=False,available_ms=9000)
        self.spans=[span('1','frontend','SERVER','e'*16,6000000000,7000000000),
                    span('2','frontend','CLIENT','1'*16,6100000000,6900000000),
                    span('3','catalog','SERVER','2'*16,6200000000,6800000000)]
        pairs=[];windows=[]
        for r in self.spans:
            if r['kind']!='SERVER':continue
            pairs.append({'service':r['service'],'trace_id':trace,'span_id':r['span_id'],
                'native_start_us':r['start_ns']//1000,'native_end_us':r['end_ns']//1000,
                'native_duration_us':(r['end_ns']-r['start_ns'])//1000,'error':False})
            windows.append(dict(run_id=self.run,service=r['service'],start_ms=5000,end_ms=10000,
                requests=1,errors=0,p95_ms=r['duration_ms'],ready=True,restart_delta=0,complete=True,available_ms=11000))
        pods=[{'run_id':self.run,'started_ms':at,'seen_ms':at+10,'services':{
            s:{'uid-'+s:{'ready':True,'deleting':False,'restarts':{'server':0}}}
            for s in ('frontend','catalog')}} for at in range(4500,10501,1000)]
        self.record=make_certificate(self.run,10000,pairs,windows,pods,{trace:'e'*16},11000,{'source':'fixture'})

    def certify(self,spans=None,record=None,cutoff=12000):
        return certify(self.spans if spans is None else spans,self.record if record is None else record,
                       self.capture,cutoff,11500)

    def test_coverage_is_recomputed_from_committed_values_and_fresh_pods(self):
        out=self.certify()
        self.assertTrue(all(r['complete'] and r['available_ms']==11500 for r in out['window_rows']))
        parents={r['service']:r['parent_span_id'] for r in out['spans']}
        self.assertEqual(parents,{'frontend':None,'catalog':'1'*16})
        self.assertEqual({r['run_id'] for r in out['spans']},{self.run})

    def test_missing_or_late_committed_server_cannot_satisfy_proof(self):
        for rows in (self.spans[:-1],self.spans[:-1]+[dict(self.spans[-1],available_ms=13000)]):
            with self.assertRaisesRegex(ValueError,'roster does not match'):self.certify(rows)

    def test_missing_client_ancestor_is_rejected(self):
        with self.assertRaisesRegex(ValueError,'ancestor is missing'):
            self.certify([r for r in self.spans if r['kind']=='SERVER'])

    def test_changed_record_or_native_value_is_rejected(self):
        bad=copy.deepcopy(self.record);bad['window_rows'][0]['requests']+=1
        with self.assertRaisesRegex(ValueError,'content changed'):self.certify(record=bad)
        bad_spans=copy.deepcopy(self.spans);bad_spans[-1]['end_ns']+=1000
        with self.assertRaisesRegex(ValueError,'differs from independent pair'):self.certify(bad_spans)

    def test_stale_window_and_unobserved_record_are_rejected(self):
        with self.assertRaisesRegex(ValueError,'stale'):self.certify(cutoff=15000)
        with self.assertRaisesRegex(ValueError,'not available'):
            certify(self.spans,self.record,self.capture,11400,11500)

    def test_true_complete_flag_cannot_replace_fresh_pod_evidence(self):
        bad=copy.deepcopy(self.record);bad['pod_samples']=[bad['pod_samples'][0],bad['pod_samples'][-1]]
        bad['record_sha256']=digest({k:v for k,v in bad.items() if k!='record_sha256'})
        with self.assertRaisesRegex(ValueError,'join did not close'):self.certify(record=bad)
