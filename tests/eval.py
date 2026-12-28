"""Deterministic Agent workflows on a private Docker + SQLite controller."""
import json
import os
import platform
import sqlite3
import subprocess
import sys
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import benchmark
import disconnect
import faults
import soak
from kitebox import Sandbox
from local import controller, docker, fixture, resources, save_report


def coding():
    # -B prevents a same-second edit from hitting a cached .pyc.
    tests = ["python", "-B", "-m", "unittest"]
    fixed = b"def add(a, b): return a + b\n"
    with Sandbox.create(workspace="coding") as box:
        volume = box.info()["workspace_id"]
        box.write_file("src/calc.py", b"def add(a, b): return a - b\n")
        box.write_file("src/test_calc.py", b"""import unittest
from calc import add
class TestAdd(unittest.TestCase):
    def test_add(self):
        self.assertEqual(add(2, 3), 5)
""")
        result = box.run(tests, cwd="src")
        assert result.exit_code == 1 and "FAIL: test_add" in result.stderr, result
        box.write_file("src/calc.py", fixed)
        result = box.run(tests, cwd="src")
        assert result.exit_code == 0 and "Ran 1 test" in result.stderr, result
    with Sandbox.create(workspace="coding") as again:
        assert again.id != box.id and again.info()["workspace_id"] == volume
        assert again.read_file("src/calc.py") == fixed
        assert again.run(tests, cwd="src").exit_code == 0
    again.release_workspace()


def long_session():
    with Sandbox.create("long", ttl_seconds=600) as box:
        before = box.budget()["executions_remaining"]
        for i in range(500):
            result = box.run(["sh", "-c", "tee -a log"], stdin=f"{i}\n")
            assert result.exit_code == 0 and result.stdout == f"{i}\n", (i, result)
        assert box.budget()["executions_remaining"] == before - 500
        assert box.read_file("log") == b"".join(f"{i}\n".encode() for i in range(500))


def large_output():
    with Sandbox.create() as box:
        data = bytes(range(256)) * 32768
        box.write_file("input", data)
        job = box.start(["sh", "-c", "tee artifact <input; exit 7"])
        # Let the output exceed the replay window before attaching.
        deadline = time.monotonic() + 35
        while job.status()["state"] != "exited":
            if time.monotonic() > deadline:
                raise TimeoutError(job.status())
            time.sleep(0.05)
        assert next(job.events()).stream == "gap"
        result = job.wait(max_output_bytes=1024)
        assert result.output_truncated and result.exit_code == 7 and 0 < len(result.stdout) <= 1024
        assert box.read_file("artifact") == data


def isolation(other):
    # Same workspace name and idempotency key must be independent per tenant.
    def create(token):
        return Sandbox.create(token=token, workspace="shared", idempotency_key="same")

    def write(box):
        return box.run(["sh", "-c", "cat >secret"], stdin=box.id, idempotency_key="same")

    tokens = [os.environ["KITEBOX_TOKEN"], other]
    with ThreadPoolExecutor(2) as pool:
        a, b = pool.map(create, tokens)
        with a, b:
            assert a.id != b.id and a.info()["workspace_id"] != b.info()["workspace_id"]
            assert all(r.exit_code == 0 for r in pool.map(write, (a, b)))
            for token, own, foreign in ((tokens[0], a, b), (other, b, a)):
                assert own.read_file("secret") == own.id.encode()
                listed = {item["id"] for item in Sandbox.list(token=token, limit=100)}
                metrics = Sandbox.metrics(token=token)
                assert own.id in listed and foreign.id not in listed
                assert own.id in metrics and foreign.id not in metrics
                workspace, = Sandbox.list_workspaces(token=token)
                assert workspace["workspace_id"] == own.info()["workspace_id"]
                url = f'{os.environ["KITEBOX_URL"]}/v1/sandboxes/{foreign.id}'
                for method, suffix in [("GET", ""), ("GET", "/files?path=secret"), ("DELETE", "")]:
                    req = Request(url + suffix, method=method, headers={"Authorization": "Bearer " + token})
                    try:
                        with urlopen(req, timeout=10):
                            raise AssertionError(f"foreign {method} {suffix} succeeded")
                    except HTTPError as exc:
                        exc.close()
                        assert exc.code == 404, exc
        a.release_workspace()
        b.release_workspace()


def cleanup_failed(path, env):
    # Recover the IDs even if a client lost the creation response. The private
    # controller is already stopped. Never delete resources by a name prefix.
    with closing(sqlite3.connect(env["KITEBOX_DB"])) as conn:
        boxes = conn.execute("SELECT tenant,id FROM boxes WHERE state <> 'Terminated'").fetchall()
        volumes = conn.execute("SELECT tenant,name,volume FROM workspaces").fetchall()
    if boxes or volumes:
        with controller(path, env):
            for tenant, box_id in boxes:
                token = env["KB_OTHER_TOKEN"] if tenant == "other" else env["KITEBOX_TOKEN"]
                Sandbox.connect(box_id, token=token).close()
            for tenant, name, volume in volumes:
                token = env["KB_OTHER_TOKEN"] if tenant == "other" else env["KITEBOX_TOKEN"]
                Sandbox.delete_workspace(name, volume, token=token)


def probe(profile):
    def memory(container):
        return int(docker("exec", container, "cat", "/sys/fs/cgroup/memory.current")) / (1 << 20)

    control = docker("run", "--rm", "--pull=never", "-d", "--init", "--read-only", "--network=none",
                     "--cap-drop=ALL", "--security-opt=no-new-privileges", "--user=65532:65532",
                     "--pids-limit=128", "--log-driver=none", f'--memory={profile["memory_mib"]}m',
                     f'--cpus={profile["cpu_millis"]/1000}', profile["image"], "sleep", "60")
    try:
        reference = memory(control)
    finally:
        docker("stop", "--time=1", control)
    with Sandbox.create(ttl_seconds=12) as box:
        expires = box.info()["expires_at"]
        delta = memory("kitebox-" + box.id) - reference
        time.sleep(max(0, expires - time.time() - 0.2))
        while time.time() < expires + 60:
            info = box.info()
            if info["state"] == "Terminated":
                assert info["reason"] == "expired" and time.time() >= expires, info
                assert not docker("ps", "-aq", "--filter", f"name=^/kitebox-{box.id}$")
                return delta, (time.time() - expires) * 1000
            time.sleep(0.1)
        raise TimeoutError(f"Sandbox {box.id} still reserved 60s after expiry")


@contextmanager
def check(report, name):
    step = report["checks"][name] = {"status": "running"}
    start = time.monotonic()
    try:
        yield
        step["status"] = "passed"
    except BaseException:
        step["status"] = "failed"
        raise
    finally:
        step["seconds"] = round(time.monotonic() - start, 2)
        print(f'{name}: {step["status"]} ({step["seconds"]}s)', flush=True)


def evaluate(report, path, env, profile):
    probes = int(os.getenv("KB_PROBES", "4"))
    if not 1 <= probes <= 1000:
        raise ValueError("KB_PROBES must be 1–1000")
    report["workload"].update(rounds=benchmark.rounds, probes=probes, controller_launch_offset_ms=500)
    metrics = report["metrics"]
    with check(report, "controller_restart_and_runtime_loss"):
        faults.exercise(path, env)
    # Leases expire on whole seconds and the controller scans every second.
    # Launch halfway through a second so random scan phase doesn't dominate comparisons.
    time.sleep((0.5 - time.time()) % 1)
    with controller(path, env, stderr=subprocess.DEVNULL) as server:
        os.environ["KITEBOX_TEST_PID"] = str(server.pid)
        with check(report, "coding_and_workspace_reattach"):
            coding()
        rss = int(subprocess.check_output(["ps", "-o", "rss=", "-p", str(server.pid)])) / 1024
        metrics["empty_controller_rss_mib"] = benchmark.summary([rss])
        with check(report, "500_commands"):
            long_session()
        with check(report, "disconnect_and_exactly_once"):
            disconnect.exercise(disconnect.python_client)
        with check(report, "large_output_and_file_integrity"):
            large_output()
        with check(report, "concurrent_tenant_isolation"):
            isolation(env["KB_OTHER_TOKEN"])
        with check(report, "concurrent_commands_renew_cancel_upload"):
            metrics.update(benchmark.run())
        with check(report, "runner_overhead_and_expiry"):
            with ThreadPoolExecutor(min(8, benchmark.concurrency)) as pool:
                delta, expiry = zip(*pool.map(probe, [profile] * probes))
            metrics["runner_delta_mib"] = benchmark.summary(delta)
            metrics["expiry_cleanup_ms"] = benchmark.summary(expiry)
        with check(report, "resource_cleanup"):
            report["remaining"] = resources(env["KITEBOX_DB"])
            assert not any(report["remaining"].values()), report["remaining"]


TARGETS = {
    "first_stdout_ms": ("p95", 100),
    "renew_ms": ("p95", 200),
    "cancel_ms": ("p95", 200),
    "empty_controller_rss_mib": ("p95", 32),
    "runner_delta_mib": ("mean", 16),
    "expiry_cleanup_ms": ("p99", 30000),
}


def compare(report, baseline=None):
    warnings = report["warnings"]
    if baseline is not None:
        if baseline.get("status") != "passed":
            raise ValueError("Baseline must be a successful evaluation")
        if any(report[key] != baseline[key] for key in ("environment", "workload")):
            warnings.append("Skipped comparison: environment or workload differs from baseline")
            baseline = None
    if baseline is not None:
        report["baseline_version"] = baseline.get("version")
    changes = report["change_percent"] = {}
    for key, (stat, limit) in TARGETS.items():
        value = report["metrics"][key][stat]
        if value > limit:
            warnings.append(f"{key}.{stat} {value} exceeds target {limit}")
        if baseline is not None:
            old = baseline["metrics"][key][stat]
            if old <= 0:
                warnings.append(f"Skipped {key}: nonpositive baseline")
                continue
            changes[key] = round(100 * (value - old) / old, 2)
            if value * 100 > old * 120:
                warnings.append(f"{key}.{stat} regressed {changes[key]}% ({old} to {value})")


def environment(profile):
    cpu = platform.processor()
    if platform.system() == "Darwin":
        cpu = subprocess.check_output(["sysctl", "-n", "machdep.cpu.brand_string"], text=True).strip()
    elif Path("/proc/cpuinfo").exists():
        cpu = next((line.split(":", 1)[1].strip() for line in Path("/proc/cpuinfo").read_text().splitlines()
                    if line.startswith("model name")), cpu)
    engine = "{{.ServerVersion}} {{.Architecture}} {{.NCPU}} {{.MemTotal}} {{.CgroupVersion}}"
    return dict(os=platform.system(), architecture=platform.machine(), cpu=cpu, cpus=os.cpu_count(),
                python=platform.python_version(), docker=docker("info", "--format", engine),
                profile={k: profile[k] for k in ("image", "cpu_millis", "memory_mib", "disk_mib")})


@contextmanager
def session(report):
    with fixture("eval") as (path, env):
        os.environ.update(KITEBOX_TOKEN=env["KITEBOX_TOKEN"], KITEBOX_URL=env["KITEBOX_URL"])
        profile = json.loads(path.read_text())["tenants"][0]["profiles"]["python"]
        binary = Path(os.getenv("KITEBOX_BIN", "bin")) / "kiteboxd"
        report["version"] = subprocess.check_output([binary, "--version"], text=True).strip()
        report["environment"] = environment(profile)
        try:
            yield path, env, profile
        except BaseException:
            db = env["KITEBOX_DB"]
            if Path(db).exists():
                # A failed Docker query must not skip cleanup or reuse the last
                # successful soak round's zero counts.
                report.pop("remaining", None)
                try:
                    report["at_failure"] = resources(db)
                except Exception as error:
                    print(f"Resource check failed: {error}", file=sys.stderr)
                try:
                    cleanup_failed(path, env)
                    report["remaining"] = resources(db)
                except Exception as error:
                    report["cleanup_error"] = str(error)[:500]
                    print(f"Cleanup or verification failed: {error}", file=sys.stderr)
            raise


def main(*, stability=False):
    output = Path(os.getenv("KB_REPORT", "dist/eval-soak.json" if stability else "dist/eval.json"))
    baseline = Path(os.getenv("KB_BASELINE", output.with_name(output.stem + "-baseline.json")))
    if baseline.resolve() == output.resolve():
        raise ValueError("KB_REPORT must be different from KB_BASELINE")
    output.parent.mkdir(parents=True, exist_ok=True)
    report = dict(status="running", started_at=int(time.time()), workload=benchmark.workload.copy(),
                  checks={}, metrics={}, warnings=[])
    try:
        previous = None
        if not stability and (baseline.exists() or "KB_BASELINE" in os.environ):
            previous = json.loads(baseline.read_text())
        with session(report) as (path, env, profile):
            if stability:
                with check(report, "stability"), controller(path, env, stderr=subprocess.DEVNULL) as server:
                    os.environ["KITEBOX_TEST_PID"] = str(server.pid)
                    soak.run(report, env, output)
                    if server.poll() is not None:
                        raise RuntimeError("Controller stopped before the soak ended")
            else:
                evaluate(report, path, env, profile)
        if stability:
            for key in ("first_stdout_ms", "renew_ms", "cancel_ms"):
                value = report["metrics"]["worst_round_p95"][key]
                limit = TARGETS[key][1]
                if value > limit:
                    report["warnings"].append(f"Worst round {key}.p95 {value} exceeds target {limit}")
        else:
            compare(report, previous)
            for key, (stat, limit) in TARGETS.items():
                print(f'{key}.{stat} = {report["metrics"][key][stat]} (target <= {limit})')
        for warning in report["warnings"]:
            print("::warning::" + warning, flush=True)
        report["status"] = "passed"
    except BaseException as error:
        report["status"] = "failed"
        line = traceback.extract_tb(error.__traceback__)[-1]
        report["error"] = f"{Path(line.filename).name}:{line.lineno} {type(error).__name__}: {error}"[:500]
        raise
    finally:
        checks = list(report["checks"].values())
        report["passed"] = sum(step["status"] == "passed" for step in checks)
        report["total"] = len(checks)
        report["pass_percent"] = round(100 * report["passed"] / len(checks), 2) if checks else None
        report["finished_at"] = int(time.time())
        save_report(output, report)
        print(f'{report["passed"]}/{len(checks)} checks passed. Report: {output}', flush=True)
    if not stability and previous is None:
        save_report(baseline, report)
        print(f"Saved first passing baseline: {baseline}")


if __name__ == "__main__":
    if sys.argv[1:] not in ([], ["--soak"]):
        raise SystemExit("usage: eval.py [--soak]")
    main(stability=bool(sys.argv[1:]))
