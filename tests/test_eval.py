"""Regression checks for the evaluation logic. No Docker or network required."""
import unittest

import benchmark
import eval as evaluation


def sample():
    return dict(status="passed", warnings=[], environment={"cpu": "test"}, workload={"concurrency": 4},
                metrics={key: {stat: limit / 2} for key, (stat, limit) in evaluation.TARGETS.items()})


class EvaluationTest(unittest.TestCase):
    def test_nearest_rank(self):
        self.assertEqual(benchmark.summary(range(100, 0, -1)),
                         dict(samples=100, mean=50.5, p50=50, p95=95, p99=99))

    def test_regression_and_absolute_target(self):
        report = sample()
        report["metrics"]["first_stdout_ms"]["p95"] = 60  # exactly 20%
        report["metrics"]["renew_ms"]["p95"] = 121
        report["metrics"]["runner_delta_mib"]["mean"] = 17
        evaluation.compare(report, sample())
        self.assertEqual(report["change_percent"]["renew_ms"], 21)
        self.assertEqual(len(report["warnings"]), 3)
        self.assertIn("renew_ms.p95 regressed", report["warnings"][0])
        self.assertIn("runner_delta_mib.mean 17 exceeds", report["warnings"][1])

    def test_mismatched_baseline_still_checks_targets(self):
        for key in ("environment", "workload"):
            old, report = sample(), sample()
            old[key] = {}
            report["metrics"]["expiry_cleanup_ms"]["p99"] = 30001
            evaluation.compare(report, old)
            self.assertFalse(report["change_percent"])
            self.assertIn("Skipped", report["warnings"][0])
            self.assertIn("expiry_cleanup_ms", report["warnings"][1])

    def test_failed_run_is_not_a_baseline(self):
        with self.assertRaises(ValueError):
            evaluation.compare(sample(), {"status": "failed"})
        report = {"checks": {}}
        with self.assertRaises(AssertionError), evaluation.check(report, "broken"):
            raise AssertionError("failed workload")
        self.assertEqual(report["checks"]["broken"]["status"], "failed")
