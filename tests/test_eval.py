"""Regression checks for the evaluation logic. No Docker or network required."""
import os
import unittest
from concurrent.futures import Future
from pathlib import Path
from threading import BrokenBarrierError
from unittest.mock import patch

import benchmark
import eval as evaluation
import soak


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

    def test_inventory_error_still_cleans_up(self):
        report = {"remaining": {"containers": 0}}
        with (patch.dict(os.environ), patch.object(evaluation, "environment", return_value={}),
              patch.object(evaluation.subprocess, "check_output", return_value="test"),
              patch.object(evaluation, "resources", side_effect=[OSError("docker ps"), {"volumes": 0}]),
              patch.object(evaluation, "cleanup_failed") as cleanup):
            with self.assertRaisesRegex(RuntimeError, "workload"), evaluation.session(report) as (_, env, _):
                Path(env["KITEBOX_DB"]).touch()
                raise RuntimeError("workload")
            cleanup.assert_called_once()
            self.assertEqual(report["remaining"], {"volumes": 0})

    def test_barrier_does_not_mask_failure(self):
        stopped, failed = Future(), Future()
        stopped.set_exception(BrokenBarrierError())
        failed.set_exception(ValueError("rejected"))
        with self.assertRaisesRegex(ValueError, "rejected"):
            benchmark.wait_all([stopped, failed])

    def test_warmup_and_spikes_do_not_signal_leaks(self):
        stats = {}
        for value in [200, 180, 10, 11, 12, 10, 11, 10, 11, 99, 12]:
            soak.record(stats, value)
        self.assertNotIn("growth", stats)
        soak.record(stats, 10)
        self.assertEqual(stats["growth"], 0)
        self.assertEqual(stats["peak"], 200)
        self.assertEqual(len(stats["recent"]), 5)

    def test_leak_detection(self):
        def workload(*args, **kwargs):
            return {key: {"samples": 1, "p95": 0} for key in (
                "closed_docker_processes", "closed_controller_rss_mib", "close_ms", "first_stdout_ms",
                "upload_ms", "create_ready_ms", "renew_ms", "cancel_ms")}

        env = dict(KB_ROUNDS="12", KITEBOX_DB="", KITEBOX_TEST_PID="")
        with (patch.object(benchmark, "run", workload), patch.object(benchmark, "rounds", 12),
              patch.object(soak, "save_report"), patch.object(soak, "resources", return_value={}),
              patch.object(soak, "descriptors", side_effect=[11] * 7 + [20] * 5)):
            with self.assertRaisesRegex(AssertionError, "9 additional file descriptors"):
                soak.run(dict(workload={}, metrics={}, warnings=[]), env, None)
