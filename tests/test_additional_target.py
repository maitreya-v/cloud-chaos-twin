import unittest
from scripts.cct10_pilot import fault_manifest,manifests


class AdditionalTargetTests(unittest.TestCase):
    def test_default_and_additional_target_keep_the_same_bounded_severity(self):
        default=fault_manifest('cct-probe-test')
        extra=fault_manifest('cct-probe-test','shippingservice')
        self.assertEqual(default['metadata']['name'],'cct-productcatalog-delay')
        self.assertEqual(extra['metadata']['name'],'cct-shipping-delay')
        self.assertEqual(extra['spec']['selector']['labelSelectors'],{'app':'shippingservice'})
        for key in ('action','mode','direction','delay','duration'):
            self.assertEqual(default['spec'][key],extra['spec'][key])
        self.assertEqual(extra['spec']['duration'],'30s')

    def test_arbitrary_targets_are_not_accepted_by_the_runner(self):
        with self.assertRaises(ValueError):fault_manifest('cct-probe-test','redis-cart')

    def test_more_generator_workers_do_not_raise_its_resource_or_arrival_limits(self):
        _,base=manifests('cct-probe-test','balanced','fault')
        _,extra=manifests('cct-probe-test','balanced','fault',32)
        a,b=(p['spec']['containers'][0] for p in (base,extra))
        self.assertEqual(a['resources'],b['resources'])
        self.assertEqual(next(e['value'] for e in a['env'] if e['name']=='CCT_CAPTURE_WORKERS'),'12')
        self.assertEqual(next(e['value'] for e in b['env'] if e['name']=='CCT_CAPTURE_WORKERS'),'32')
        with self.assertRaises(ValueError):manifests('cct-probe-test','balanced','fault',100)
