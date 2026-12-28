"""Offline checks of scoring and model selection. No Docker, credentials or model requests."""
import io
import json
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

import agent_eval as agent
import codex_eval as codex


class AgentEvalTest(unittest.TestCase):
    def test_wrong_credentials_model_or_effort_stops_before_turn(self):
        for account, model, effort in [("apiKey", codex.MODEL, "high"), ("chatgpt", "other", "high"),
                                       ("chatgpt", codex.MODEL, "low")]:
            replies = {"initialize": {}, "account/read": {"account": {"type": account}},
                       "thread/start": dict(model=model, modelProvider="openai", reasoningEffort=effort)}
            cli = SimpleNamespace(stdin=io.StringIO(), stdout=io.StringIO("".join(
                json.dumps(dict(id=method, result=reply)) + "\n" for method, reply in replies.items())))
            with self.assertRaises(codex.CodexError):
                codex.turn(cli, "/tmp", "test", [], None)
            self.assertNotIn("turn/start", cli.stdin.getvalue())

    def test_only_project_files(self):
        box = Mock()
        trial = agent.Trial(box, dict(scenario="repair"))
        with self.assertRaises(AssertionError):
            trial.invoke("kb_write", {"path": "test_intervals.py", "text": ""})
        with self.assertRaises(AssertionError):
            trial.invoke("kb_read", {"path": "../other"})
        box.write_file.assert_not_called()
        box.read_file.assert_not_called()

    def test_tdd_requires_failure_before_edit_and_unchanged_tests(self):
        box = Mock()
        trial = agent.Trial(box, dict(scenario="tdd"))
        trial.calls.extend([dict(tool="kb_write", path="test_batches.py"), dict(tool="kb_run", exit_code=0),
                            dict(tool="kb_write", path="batches.py"), dict(tool="kb_run", exit_code=0)])
        with self.assertRaisesRegex(AssertionError, "Missing red"):
            trial.check()
        trial.calls[1].update(exit_code=1, red=True)
        trial.red_tests = b"original"
        box.read_file.return_value = b"changed"
        with self.assertRaisesRegex(AssertionError, "Tests changed"):
            trial.check()
        box.read_file.return_value = b"original"
        trial.check()

    def test_recovery_rejects_replay_and_wrong_cursor(self):
        trial = agent.Trial(Mock(), dict(scenario="recover"), Mock())
        trial.interrupted = ("order", 1)
        with patch.object(agent.Sandbox, "connect") as client:
            with self.assertRaisesRegex(AssertionError, "submit"):
                trial.invoke("kb_run", {})
            with self.assertRaisesRegex(AssertionError, "cursor"):
                trial.invoke("kb_resume", dict(execution_id="order", after=0))
            client.return_value.start.assert_not_called()
            client.return_value.execution.assert_not_called()

    def test_cleanup_is_required_and_does_not_hide_a_client_failure(self):
        with patch.object(agent, "exercise") as run, patch.object(agent, "resources") as inspect:
            record = {}
            inspect.return_value = {"containers": 1}
            with self.assertRaisesRegex(RuntimeError, "Resources remain"):
                agent.measure(record, "")
            self.assertEqual(record["status"], "sandbox_failed")
            self.assertFalse(record["clean"])
            run.side_effect = codex.CodexError("no login")
            inspect.side_effect = OSError("docker unavailable")
            record = {}
            with self.assertRaisesRegex(codex.CodexError, "no login"):
                agent.measure(record, "")
            self.assertEqual(record["status"], "model_error")

    def test_distinguishes_model_and_sandbox_failures(self):
        report = {"trials": [
            dict(scenario="generate", status="agent_failed", clean=True, calls=[dict(tool="kb_run", ms=11)]),
            dict(scenario="recover", status="passed", clean=True, side_effects=1),
            dict(scenario="repair", status="sandbox_failed", clean=False),
            dict(scenario="long", status="model_error", clean=True),
        ]}
        agent.summarize(report)
        self.assertEqual(report["pass_percent"], 25)
        self.assertEqual(report["metrics"]["sandbox_failures"], 1)
        self.assertEqual(report["metrics"]["cleaned"], 3)
        self.assertEqual(report["metrics"]["recovered"], 1)
        self.assertEqual(report["metrics"]["tool_ms"]["samples"], 1)
