import json
from pathlib import Path
import tempfile
import unittest
from scripts.select_timing_model import read_development,select


class TimingSelectionTests(unittest.TestCase):
    def test_whole_run_training_and_validation_must_be_disjoint(self):
        with self.assertRaisesRegex(ValueError,'disjoint whole'):
            select([{'run_id':'same'}],[{'run_id':'same'}])

    def test_original_heldout_run_cannot_be_selected_as_validation_data(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)/'campaign';run=root/'runs/test';run.mkdir(parents=True)
            (run/'receipt.json').write_text(json.dumps({'run_id':'test','passed':True,'coverage_review':{'verified':True}}))
            (root/'receipt.json').write_text(json.dumps({'restoration_errors':[]}))
            (root/'calibration.frozen.json').write_text(json.dumps({'native':{'split':{'validation':['validation'],'test':['test']}}}))
            with self.assertRaisesRegex(ValueError,'held-out tests are not selection data'):read_development(run)
