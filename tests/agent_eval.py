"""Manual, subscription-backed evaluation. Model calls are never part of make test or CI."""
import os
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
from pathlib import Path
from threading import Event
from urllib.error import HTTPError

import codex_eval as codex
import disconnect
from agent_tasks import TASKS
from benchmark import summary
from eval import session
from kitebox import Sandbox, StreamError
from local import controller, resources, save_report

LEASE = 12
PYTHON = ["python", "-B"]


@contextmanager
def renew_during_trial(box, record):
    stop = Event()
    record["renewals"] = 0

    def renew():
        expires = box.info()["expires_at"]
        while not stop.wait(LEASE / 3):
            info = box.renew(LEASE)
            if info["state"] != "Ready" or info["expires_at"] <= expires:
                raise RuntimeError("Lease did not advance")
            record["renewals"] += 1
            expires = info["expires_at"]

    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(renew)
        try:
            yield
        finally:
            stop.set()
            future.result()


class Trial:
    def __init__(self, box, record, proxy=None):
        self.box, self.record, self.proxy = box, record, proxy
        self.name = record["scenario"]
        self.task = task = TASKS[self.name]
        self.calls = record["calls"] = []
        self.readable = sorted(set(task.initial) | set(task.writable) | ({task.output} if task.output else set()))
        self.interrupted = None
        self.red_tests = None

    def tools(self):
        tools = [
            codex.tool("kb_read", "Read a project file.", path=dict(type="string", enum=self.readable)),
            codex.tool("kb_run", "Run python -B " + " ".join(self.task.command) +
                       (" with stdin " + repr(self.task.stdin) if self.task.stdin else "")),
        ]
        if self.task.writable:
            tools.append(codex.tool("kb_write", "Create or replace one UTF-8 file.",
                                    path=dict(type="string", enum=list(self.task.writable)), text=dict(type="string")))
        if self.proxy:
            tools.append(codex.tool("kb_resume", "Resume the original execution after the last received event.",
                                    execution_id=dict(type="string"), after=dict(type="integer")))
        return tools

    def invoke(self, tool, args):
        assert len(self.calls) < 20, "Tool budget exceeded"
        start = time.monotonic()
        event = {"tool": tool}
        self.calls.append(event)
        try:
            if tool == "kb_read":
                path = args["path"]
                assert path in self.readable, "Unexpected read path"
                event["path"] = path
                try:
                    return self.box.read_file(path, limit=16384).decode()
                except HTTPError as error:
                    if error.code != 404:
                        raise
                    error.close()
                    event["missing"] = True
                    return {"error": "File not found"}
            if tool == "kb_write":
                path, data = args["path"], args["text"].encode()
                assert path in self.task.writable and len(data) <= 16384, "Invalid write"
                event["path"] = path
                self.box.write_file(path, data)
                return {"written": len(data)}
            if self.proxy:
                return self.recover(tool, args, event)
            assert tool == "kb_run", "Unexpected tool"
            return self.run(event)
        finally:
            event["ms"] = round((time.monotonic() - start) * 1000, 2)

    def run(self, event):
        if self.name == "long":
            expires = self.box.info()["expires_at"]
            before = self.record["renewals"]
        result = self.box.run([*PYTHON, *self.task.command], stdin=self.task.stdin,
                              timeout_seconds=60, max_output_bytes=4096)
        event["exit_code"] = result.exit_code
        if result.exit_code == 1 and "FAIL:" in result.stderr and "AssertionError" in result.stderr:
            event["red"] = True
            if self.name == "tdd" and self.red_tests is None:
                self.red_tests = self.box.read_file("test_batches.py", limit=16384)
        if self.name == "long":
            event.update(crossed_expiry=time.time() > expires, renewals=self.record["renewals"] - before)
        return dict(exit_code=result.exit_code, stdout=result.stdout, stderr=result.stderr)

    def recover(self, tool, args, event):
        # The existing fault proxy drops the accepted POST reply and the first SSE connection.
        box = Sandbox.connect(self.box.id, base_url=self.proxy.url)
        if tool == "kb_run":
            assert self.interrupted is None, "Agent tried to submit the order again"
            job = box.start([*PYTHON, *self.task.command])
            prefix = bytearray()
            try:
                for part in job.events(retries=0):
                    prefix.extend(part.data)
            except StreamError as error:
                if prefix != b"accepted\n" or error.last_event_id != 1:
                    raise RuntimeError("Unexpected interruption point")
                self.interrupted = (job.id, error.last_event_id)
                event["interrupted"] = True
                return dict(status="interrupted", execution_id=job.id, after=error.last_event_id,
                            stdout=prefix.decode())
            raise RuntimeError("Expected a real SSE interruption")
        assert tool == "kb_resume" and (args["execution_id"], args["after"]) == self.interrupted, "Wrong cursor or ID"
        tail = list(box.execution(args["execution_id"]).events(after=args["after"], retries=0))
        if not tail or b"".join(e.data for e in tail) != b"committed\n" or tail[-1].result["exit_code"] != 0:
            raise RuntimeError("Missing or duplicate resumed output")
        event["exit_code"] = 0
        return dict(exit_code=0, stdout="committed\n")

    def check(self):
        task, box = self.task, self.box
        steps = [(e["tool"], None if e.get("missing") else e.get("path")) for e in self.calls]
        runs = [e for e in self.calls if e["tool"] in ("kb_run", "kb_resume")]
        assert runs and runs[-1].get("exit_code") == 0, "Agent did not verify a successful run"
        last_run = max(i for i, (tool, _) in enumerate(steps) if tool in ("kb_run", "kb_resume"))
        assert all(("kb_write", path) in steps for path in task.writable), "Missing file edit"
        assert not any(t == "kb_write" for t, _ in steps[last_run:]), "Edits after final verification"
        if task.output:
            assert ("kb_read", task.output) in steps[last_run:], "Agent did not check the result file"
        if self.name == "generate":
            result = box.run([*PYTHON, *task.command], stdin=" a\nZ\nz  \n\n é\nA\n")
            assert result.exit_code == 0 and result.stdout.splitlines() == ["a", "z", "é"], "Incorrect CLI output"
        if self.name in ("repair", "refactor"):
            for path in set(task.initial) & set(task.writable):
                assert ("kb_read", path) in steps, "Source was not inspected"
                assert steps.index(("kb_read", path)) < steps.index(("kb_write", path)), "Edit before read"
        if self.name in ("repair", "tdd"):
            source = "intervals.py" if self.name == "repair" else "batches.py"
            assert any(e.get("red") for e in self.calls[:steps.index(("kb_write", source))]), "Missing red test"
            if self.name == "tdd":
                assert box.read_file("test_batches.py", limit=16384) == self.red_tests, "Tests changed after red"
        if self.name == "long":
            job = runs[-1]
            if not job["crossed_expiry"] or job["renewals"] < 2 or job["ms"] < 39000:
                raise RuntimeError("Worker did not run through multiple lease renewals")
            expected = b"1\n5\n14\n30\n55\n91\n140\n204\n"
            assert box.read_file(task.output, limit=16384) == expected, "Incorrect checkpoints"
        if self.name == "recover":
            keys, cursors = self.proxy.keys, self.proxy.cursors
            if len(keys) != 2 or keys[0] != keys[1] or cursors != ["0", "1"]:
                raise RuntimeError("Idempotency key or SSE cursor mismatch")
            if box.read_file(task.output, limit=16384) != b"order-17\n":
                raise RuntimeError("Order did not commit exactly once")
            self.record.update(cursors=cursors, submission_attempts=len(keys), side_effects=1)


def verify(box, task):
    if task.verify:
        result = box.run([*PYTHON, "-c", task.verify], max_output_bytes=2048)
        assert result.exit_code == 0, "Independent checks failed"
    if task.command == ("-m", "unittest"):
        result = box.run([*PYTHON, *task.command], max_output_bytes=2048)
        assert result.exit_code == 0 and "Ran 0 tests" not in result.stderr and "OK" in result.stderr, "Retest failed"


def exercise(record):
    name = record["scenario"]
    task = TASKS[name]
    workspace = "prices" if name == "refactor" else None
    box = Sandbox.create(workspace=workspace, ttl_seconds=LEASE if name == "long" else 360)
    try:
        with box, (renew_during_trial(box, record) if name == "long" else nullcontext()), \
                (disconnect.proxy() if name == "recover" else nullcontext()) as proxy:
            for path, data in task.initial.items():
                box.write_file(path, data.encode())
            trial = Trial(box, record, proxy)
            codex.run(task.prompt, trial.tools(), trial.invoke)
            trial.check()
            if not workspace:
                verify(box, task)
                return
            volume = box.info()["workspace_id"]
            files = {path: box.read_file(path, limit=16384) for path in task.writable}
        with Sandbox.create(workspace=workspace) as again:
            if (box.id == again.id or again.info()["workspace_id"] != volume or
                    any(again.read_file(path, limit=16384) != data for path, data in files.items())):
                raise RuntimeError("Workspace contents changed on reattach")
            record["reattached"] = True
            verify(again, task)
    finally:
        if workspace:
            box.release_workspace()


def measure(trial, db):
    start = time.monotonic()
    try:
        exercise(trial)
    except AssertionError as error:
        # Keep sampling independent tasks if a model solution did not pass.
        trial.update(status="agent_failed", error=str(error))
    except (codex.CodexError, subprocess.SubprocessError, BrokenPipeError):
        trial["status"] = "model_error"
        raise
    except (OSError, RuntimeError):
        trial["status"] = "sandbox_failed"
        raise
    finally:
        trial["seconds"] = round(time.monotonic() - start, 2)
    # On infrastructure errors session() already inspects and cleans up the
    # private DB. Don't mask the original exception with a second Docker error.
    remaining = resources(db)
    trial["clean"] = not any(remaining.values())
    if not trial["clean"]:
        trial["status"] = "sandbox_failed"
        raise RuntimeError("Resources remain after trial")
    if "error" not in trial:
        trial["status"] = "passed"
    return remaining


def summarize(report):
    trials = report["trials"]
    calls = [e for t in trials for e in t.get("calls", [])]
    recovered = [t for t in trials if t["scenario"] == "recover"]
    passed = sum(t["status"] == "passed" for t in trials)
    report.update(passed=passed, total=len(trials), pass_percent=round(100 * passed / len(trials), 2) if trials else None)
    report["metrics"] = dict(
        sandbox_failures=sum(t["status"] == "sandbox_failed" for t in trials),
        recovered=sum(t.get("side_effects") == 1 for t in recovered), recovery_trials=len(recovered),
        cleaned=sum(t.get("clean") is True for t in trials),
        tool_ms=summary(e["ms"] for e in calls) if calls else None,
        by_tool_ms={k: summary(e["ms"] for e in calls if e["tool"] == k) for k in sorted({e["tool"] for e in calls})})


def main():
    rounds = int(os.getenv("KB_ROUNDS", "3"))
    if not 1 <= rounds <= 3:
        raise ValueError("Use KB_ROUNDS=1..3 for a manual evaluation")
    output = Path(os.getenv("KB_REPORT", "dist/eval-agent.json"))
    output.parent.mkdir(parents=True, exist_ok=True)
    report = dict(status="running", started_at=int(time.time()), model=codex.MODEL, effort=codex.EFFORT,
                  planned=rounds * len(TASKS), trials=[])
    try:
        report["codex"] = subprocess.check_output(["codex", "--version"], text=True, timeout=10).strip()
        with session(report) as (path, env, _), controller(path, env, stderr=subprocess.DEVNULL):
            for i in range(rounds):
                for name in TASKS:
                    trial = dict(scenario=name, round=i + 1, status="error")
                    report["trials"].append(trial)
                    print(f'[{len(report["trials"])}/{report["planned"]}] {name}', flush=True)
                    report["remaining"] = measure(trial, env["KITEBOX_DB"])
                    summarize(report)
                    save_report(output, report)
                    print(f'  {trial["status"]} ({trial["seconds"]}s) {trial.get("error", "")}', flush=True)
        if report["passed"] != report["planned"]:
            raise AssertionError("One or more agent tasks failed")
        report["status"] = "passed"
    except BaseException as error:
        report.update(status="failed", error=f"{type(error).__name__}: {error}"[:400])
        raise
    finally:
        report["finished_at"] = int(time.time())
        summarize(report)
        save_report(output, report)
        print(f'{report["passed"]}/{report["planned"]} passed. Report: {output}', flush=True)


if __name__ == "__main__":
    main()
