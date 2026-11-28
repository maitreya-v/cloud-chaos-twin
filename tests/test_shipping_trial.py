import copy
import json
import unittest
from unittest.mock import patch

from scripts.shipping_trial import ROOT, SHIPPING, expanded_policy, admission_checks


class ShippingTrialTests(unittest.TestCase):
    def original(self):
        spec = json.loads((ROOT/'infra/chaos-mesh/admission-policy.json').read_text())['items'][0]['spec']
        spec['validations'][3]['expression'] = spec['validations'][3]['expression'].replace(SHIPPING, '')
        spec['validations'][3]['message'] = 'Use the approved productcatalog pilot name/selector or isolated runtime canary.'
        return spec

    def test_extension_preserves_all_other_policy_checks(self):
        old = self.original()
        snapshot = copy.deepcopy(old)
        new = expanded_policy(old)
        self.assertEqual(old, snapshot)
        self.assertIn(SHIPPING, new['validations'][3]['expression'])
        new['validations'][3] = old['validations'][3]
        self.assertEqual(old, new)

    def test_external_policy_changes_are_not_overwritten(self):
        for key, value in [('failurePolicy', 'Ignore'), ('matchConditions', [])]:
            old = self.original()
            old[key] = value
            with self.assertRaisesRegex(ValueError, 'outside the reviewed scope'):
                expanded_policy(old)
        old = self.original()
        old['validations'][5]['expression'] = 'true'
        with self.assertRaisesRegex(ValueError, 'outside the reviewed scope'):
            expanded_policy(old)

    def test_auth_failure_cannot_count_as_a_successful_rejection(self):
        with patch('scripts.shipping_trial.pilot.kube', side_effect=RuntimeError('Forbidden: cannot create resource')):
            with self.assertRaisesRegex(RuntimeError, 'Forbidden'):
                admission_checks('cct-probe-check')
        with patch('scripts.shipping_trial.pilot.kube', return_value=''):
            with self.assertRaisesRegex(ValueError, 'Unexpected admission result: other target'):
                admission_checks('cct-probe-check')

    def test_waits_for_policy_propagation_before_variant_checks(self):
        denied = RuntimeError('admission webhook "cct-networkchaos-scope" denied the request')
        with patch('scripts.shipping_trial.time.sleep') as sleep, patch(
                'scripts.shipping_trial.pilot.kube', side_effect=[denied, ''] + [''] * 2 + [denied] * 13) as kube:
            checks = admission_checks('cct-probe-check')
        self.assertEqual(len(checks), 15)
        self.assertEqual(sleep.call_count, 1)
        self.assertEqual(kube.call_count, 17)


if __name__ == '__main__':
    unittest.main()
