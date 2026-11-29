import inspect
import os
from pathlib import Path
import runpy
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from scripts.cct10_pilot import manifests,run_protocol
from scripts.validate_cct10 import capture_options,parse_args


class CaptureDispatchTests(unittest.TestCase):
    def test_campaign_options_bind_to_actual_capture_api_before_mutation(self):
        args=parse_args(['--session-id','cct-validation-test','--after-pair','unused',
                         '--near-limit','--test-target','shippingservice','--workers','24'])
        options=capture_options(None,None,'fault',args.test_target,args.workers)
        bound=inspect.signature(run_protocol).bind('cct-probe-test',None,**options)
        self.assertEqual(bound.arguments['target_service'],'shippingservice')
        self.assertEqual(bound.arguments['workers'],24)
        _,pod=manifests('cct-probe-test','balanced','fault',bound.arguments['workers'])
        env={e['name']:e['value'] for e in pod['spec']['containers'][0]['env']}
        self.assertEqual(env['CCT_CAPTURE_WORKERS'],'24')
        with patch.dict(os.environ,env),patch.dict(sys.modules,{'requests':SimpleNamespace()}):
            workload=runpy.run_path(str(Path(__file__).resolve().parents[1]/'workload/balanced_capture.py'))
        self.assertEqual(workload['WORKERS'],24)

    def test_default_preserves_remote_24_worker_capacity_and_catalog_target(self):
        args=parse_args(['--session-id','cct-validation-test','--after-pair','unused'])
        self.assertEqual((args.workers,args.test_target),(24,'productcatalogservice'))

    def test_unsupported_worker_capacity_fails_before_capture(self):
        with self.assertRaisesRegex(ValueError,'worker allowance'):
            run_protocol('cct-probe-test',workers=100)
