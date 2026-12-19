import copy
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from evaluate_release import PROTOCOL, fetch, percentile, summarize


class ReleaseGatesTest(unittest.TestCase):
    def setUp(self):
        self.protocol = json.loads(PROTOCOL.read_text())
        self.protocol.update(small_cases=['small'], large_cases=['large'])
        self.cases = [dict(case=name, format=fmt, status='passed', prediction_error=.01,
                           regret=.02 if name == 'small' else None, complete_sample=name == 'small',
                           unreliable=name == 'large', search_complete=True, full_configuration_search_complete=fmt == 'orc')
                      for fmt in ('parquet', 'orc') for name in ('small', 'large')]

    def test_nearest_rank_uses_the_worst_example_in_small_suites(self):
        self.assertEqual(9, percentile(list(range(10)), .95))

    def test_nonfinite_or_negative_observations_are_rejected(self):
        for value in (float('nan'), float('inf'), -1):
            with self.assertRaises(ValueError):
                percentile([.01, value], .95)

    def test_passes_and_separates_partial_samples_and_full_oracle_counts(self):
        for fmt, group in summarize(self.cases, self.protocol).items():
            self.assertTrue(group['passed_gates'])
            self.assertEqual(1, group['partial_samples'])
            self.assertEqual(1, group['regret_examples'])
            self.assertEqual(2 if fmt == 'parquet' else 0, group['incomplete_full_configuration_search'])

    def test_failures_stay_in_the_denominator(self):
        self.cases[0] = dict(case='small', format='parquet', status='failed', reason='timeout')
        group = summarize(self.cases, self.protocol)['parquet']
        self.assertEqual(2, group['attempted']); self.assertEqual(1, group['failed'])
        self.assertFalse(group['passed_gates'])

    def test_incomplete_oracle_is_not_zero_regret(self):
        self.cases[0]['regret'] = None
        self.assertFalse(summarize(self.cases, self.protocol)['parquet']['passed_gates'])

    def test_bad_prediction_and_regret_each_fail_their_gate(self):
        for field in ('prediction_error', 'regret'):
            cases = copy.deepcopy(self.cases); cases[0][field] = .9
            self.assertFalse(summarize(cases, self.protocol)['parquet']['passed_gates'])

    def test_missing_case_cannot_pass(self):
        self.assertFalse(summarize(self.cases[1:], self.protocol)['parquet']['passed_gates'])

    def test_source_lock_refuses_changed_cached_data_without_network(self):
        with tempfile.TemporaryDirectory() as name:
            folder = Path(name); (folder / 'fixture.zip').write_bytes(b'changed')
            source = dict(id='fixture', sha256=hashlib.sha256(b'original').hexdigest(), url='https://invalid.example/')
            with self.assertRaisesRegex(RuntimeError, 'checksum mismatch'):
                fetch(dict(sources=[source]), folder)


if __name__ == '__main__':
    unittest.main()
