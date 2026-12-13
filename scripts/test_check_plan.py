#!/usr/bin/env python3
"""Regression tests for the stage-3 corpus quality gate; use the pinned corpus Python."""
import unittest
from check_plan import validate_quality


class PlanQualityTest(unittest.TestCase):
    def test_warning_does_not_waive_the_fixed_error_limit(self):
        with self.assertRaises(RuntimeError):
            validate_quality(0.9, 0.03, {}, False, 0, 0.03, True)

    def test_full_oracle_requires_a_measured_regret_within_limit(self):
        for regret in (None, -0.01, 0.1):
            with self.assertRaises(RuntimeError):
                validate_quality(0, 0.01, dict(status='complete-oracle', regret=regret), True, 0, 0.01, False)

    def test_selection_must_not_lose_to_another_measured_finalist(self):
        with self.assertRaises(RuntimeError):
            validate_quality(0, 0.03, {}, False, 4.1, 0.03, True)

    def test_explicit_adversarial_limit_still_requires_a_warning(self):
        validate_quality(0.2267, 0.30, {}, False, 0, 0.10, True)
        with self.assertRaises(RuntimeError):
            validate_quality(0.2267, 0.30, {}, False, 0, 0.10, False)


if __name__ == '__main__':
    unittest.main()
