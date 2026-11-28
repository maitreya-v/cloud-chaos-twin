import copy
import unittest

from analytics.campaign_compare import summarize_evaluations, verify_evaluations
from analytics.demo import BASE, SERVICES, fixture
from analytics.evaluate import evaluate
from analytics.forecast import predict
from analytics.health import fit


class CampaignComparisonTests(unittest.TestCase):
    def test_scores_must_reproduce_from_original_predictions_and_outcomes(self):
        spans, windows, split = fixture()
        cal = fit(windows, split, {'synthetic-train': [BASE, BASE+30000]})
        p = predict(spans, windows, 'synthetic-test', SERVICES, BASE+30000, cal, near_limit=True)
        saved = [evaluate(p, windows, cal, 'synthetic test fixture', allow_observed_pending=True)]
        verify_evaluations([p], windows, cal, cal, saved)
        saved[0]['forecasts'][0]['tp'] += 1
        with self.assertRaisesRegex(ValueError, 'do not reproduce'):
            verify_evaluations([p], windows, cal, cal, saved)

    def evaluations(self):
        spans, windows, split = fixture()
        cal = fit(windows, split, {'synthetic-train': [BASE, BASE+30000]})
        prediction = predict(spans, windows, 'synthetic-test', SERVICES, BASE+30000, cal, near_limit=True)
        return [evaluate(prediction, windows, cal, 'synthetic test fixture', allow_observed_pending=True)]

    def test_preserves_all_methods_and_empty_denominators(self):
        data = self.evaluations()
        out = summarize_evaluations(data)
        self.assertEqual(len(out['methods']), 6)
        for m in out['methods']:
            raw = next(f for f in data[0]['forecasts'] if f['method'] == m['method'] and f['horizon_ms'] == 30000)
            self.assertEqual(m['micro_f1'], raw['f1'])
            self.assertEqual((m['tp'], m['fp'], m['fn']), (raw['tp'], raw['fp'], raw['fn']))

    def test_missing_method_mixed_populations_and_duplicate_cutoffs_fail(self):
        data = self.evaluations()
        with self.assertRaisesRegex(ValueError, 'Repeated decision'):
            summarize_evaluations(data+copy.deepcopy(data))
        missing = copy.deepcopy(data)
        missing[0]['forecasts'] = [f for f in missing[0]['forecasts'] if f['method'] != 'near_limit']
        with self.assertRaisesRegex(ValueError, 'all six'):
            summarize_evaluations(missing)
        mixed = copy.deepcopy(data)
        next(f for f in mixed[0]['forecasts'] if f['method'] == 'near_limit')['scorable_count'] += 1
        with self.assertRaisesRegex(ValueError, 'different scoring populations'):
            summarize_evaluations(mixed)
