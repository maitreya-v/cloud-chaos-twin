import copy
import json
from pathlib import Path
import unittest

from chaos.loss_scope import scoped_spec
from scripts.cct10_pilot import fault_manifest


class PacketLossTests(unittest.TestCase):
    def test_loss_is_fixed_and_other_targets_are_rejected(self):
        obj=fault_manifest('cct-probe-test',mechanism='loss')
        self.assertEqual(obj['spec']['loss'],{'loss':'10','correlation':'0'})
        self.assertEqual(obj['spec']['duration'],'30s')
        self.assertEqual(obj['spec']['mode'],'one')
        with self.assertRaises(ValueError):fault_manifest('cct-probe-test','shippingservice','loss')
        with self.assertRaises(ValueError):fault_manifest('cct-probe-test',mechanism='partition')

    def test_policy_keeps_shared_restrictions_and_rejects_changed_layout(self):
        path=Path(__file__).resolve().parents[1]/'infra/chaos-mesh/admission-policy.json'
        original=json.loads(path.read_text())['items'][0]['spec'];saved=copy.deepcopy(original)
        extended=scoped_spec(original)
        self.assertEqual(original,saved)
        for index in (0,2,4,5,10,11,12,13,14):
            self.assertEqual(original['validations'][index],extended['validations'][index])
        self.assertIn('kubernetes-admin',extended['validations'][1]['expression'])
        bad=copy.deepcopy(original);bad['validations'].pop()
        with self.assertRaises(ValueError):scoped_spec(bad)
