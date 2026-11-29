import unittest
from scripts.verify_loss_capture import verify_rebuilt_windows


class LossReproductionTests(unittest.TestCase):
    def test_new_review_time_does_not_replace_historical_delivery(self):
        saved=[{'end_ms':5000,'requests':25,'available_ms':6000}]
        rebuilt=[{'end_ms':5000,'requests':25,'available_ms':9000}]
        self.assertIs(verify_rebuilt_windows(rebuilt,saved,5500),saved)
        self.assertEqual(saved[0]['available_ms'],6000)

    def test_changed_measurement_is_not_a_review_timestamp_difference(self):
        with self.assertRaisesRegex(ValueError,'observations do not reproduce'):
            verify_rebuilt_windows([{'end_ms':5000,'requests':24,'available_ms':9000}],
                                   [{'end_ms':5000,'requests':25,'available_ms':6000}],5500)

    def test_backdated_availability_is_rejected(self):
        with self.assertRaisesRegex(ValueError,'precedes its captured source'):
            verify_rebuilt_windows([{'end_ms':5000,'available_ms':9000}],
                                   [{'end_ms':5000,'available_ms':5400}],5500)
