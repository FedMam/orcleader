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


class ResourceLimitsTest(unittest.TestCase):
    def setUp(self):
        self.metrics = dict(seconds=.1, peak_rss_bytes=1 << 20, exit_code=0, timed_out=False)
        self.protocol = dict(rss_limit_mib=1)

    def test_exact_rss_limit_is_allowed_and_excess_is_rejected(self):
        from evaluate_release import validate_resources
        validate_resources(self.metrics, 1, self.protocol)
        self.metrics['peak_rss_bytes'] += 1
        with self.assertRaisesRegex(RuntimeError, 'RSS budget exceeded'):
            validate_resources(self.metrics, 1, self.protocol)

    def test_missing_rss_and_failed_process_are_rejected(self):
        from evaluate_release import validate_resources
        for changes in [dict(peak_rss_bytes=None), dict(peak_rss_bytes=-1), dict(exit_code=1), dict(timed_out=True), dict(seconds=2)]:
            with self.assertRaises(RuntimeError):
                validate_resources(dict(self.metrics, **changes), 1, self.protocol)

    def test_platform_rss_units_and_final_measurement(self):
        from evaluate_release import parse_rss
        self.assertEqual(1234, parse_rss('1234 maximum resident set size', 'Darwin'))
        self.assertEqual(1234 * 1024, parse_rss('Maximum resident set size (kbytes): 1234', 'Linux'))
        self.assertEqual(2048, parse_rss('Maximum resident set size (kbytes): 9999\nMaximum resident set size (kbytes): 2', 'Linux'))
        self.assertIsNone(parse_rss('no measurement', 'Linux'))

    def test_profile_enforces_rss_on_actual_process_result(self):
        from evaluate_release import profile
        from unittest.mock import patch
        class Process:
            def __init__(self, *args, **kwargs):
                kwargs['stderr'].write('3145728 maximum resident set size\n')
            def wait(self, timeout=None):
                return 0
        with tempfile.TemporaryDirectory() as name, patch('evaluate_release.platform.system', return_value='Darwin'), patch('evaluate_release.subprocess.Popen', Process):
            with self.assertRaisesRegex(RuntimeError, 'RSS budget exceeded'):
                profile(['dummy'], Path(name) / 'phase', 1, self.protocol)
            metrics = json.loads((Path(name) / 'phase.resources.json').read_text())
            self.assertEqual(3145728, metrics['peak_rss_bytes'])

    def test_timeout_kills_the_process_group_and_records_failure(self):
        import subprocess
        from evaluate_release import profile
        from unittest.mock import Mock, patch
        process = Mock(pid=1234); process.wait.side_effect = [subprocess.TimeoutExpired('dummy', 1), -9]
        with tempfile.TemporaryDirectory() as name, patch('evaluate_release.subprocess.Popen', return_value=process), patch('evaluate_release.os.killpg') as kill:
            with self.assertRaisesRegex(RuntimeError, 'wall-time budget'):
                profile(['dummy'], Path(name) / 'phase', .01, self.protocol)
            kill.assert_called_once()
            self.assertEqual(1234, kill.call_args.args[0])
            self.assertTrue(json.loads((Path(name) / 'phase.resources.json').read_text())['timed_out'])


if __name__ == '__main__':
    unittest.main()
