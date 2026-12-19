import unittest
from forecast_quality import validate, components


class ProductionForecastQualityTest(unittest.TestCase):
    def test_poor_prediction_cannot_pass_on_a_correct_round_trip(self):
        with self.assertRaises(RuntimeError):
            validate(.21, 0, 'output-schema-and-metadata-v1')

    def test_incomplete_oracle_does_not_invent_regret(self):
        validate(.01, None, 'output-schema-and-metadata-v1')
        with self.assertRaises(RuntimeError):
            validate(.01, .11, 'output-schema-and-metadata-v1')

    def test_missing_scope_or_nan_cannot_pass(self):
        for error, scope in [(float('nan'), 'output-schema-and-metadata-v1'), (.01, 'normalized-only')]:
            with self.assertRaises(RuntimeError):
                validate(error, 0, scope)

    def test_components_keep_offsetting_errors_visible(self):
        report = components({'data': 110, 'tail': 10}, {'data': 100, 'tail': 20}, ['data', 'tail'])
        self.assertEqual(10, report['data']['absolute_error'])
        self.assertEqual(10, report['tail']['absolute_error'])
        self.assertEqual(.5, report['tail']['relative_error'])


if __name__ == '__main__':
    unittest.main()
