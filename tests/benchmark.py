"""Concurrent cached-image Docker benchmark. Invoke with make bench."""
import json
import math
import os
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, BoundedSemaphore, BrokenBarrierError, Lock

from kitebox import Sandbox

if not __debug__:
    raise RuntimeError("Run with Python assertions enabled")

concurrency = int(os.environ.get("KB_CONCURRENCY", "4"))
rounds = int(os.environ.get("KB_ROUNDS", "3"))
commands = int(os.environ.get("KB_COMMANDS", "10"))
streams = int(os.environ.get("KB_STREAMS", "1"))
upload_mib = int(os.environ.get("KB_UPLOAD_MIB", "1"))
if not (1 <= concurrency <= 64 and rounds >= 1 and 1 <= streams <= 8
        and streams * concurrency <= 128 and streams <= commands <= 4093 and 1 <= upload_mib <= 48):
    raise ValueError("expected 1–64 boxes, positive rounds, 1–8 streams per box (128 total), "
                     "one or more commands per stream (4093 per box max), 1–48 MiB upload")
workload = {"concurrency": concurrency, "streams_per_box": streams, "commands_per_box": commands,
            "upload_mib": upload_mib}
samples = {}
lock = Lock()
transfers = BoundedSemaphore(8)
# Match the server's control budget. Queueing counts towards first-output latency.
controls = BoundedSemaphore(64)
payload = bytes(upload_mib << 20)


def sample(name, value):
    with lock:
        samples.setdefault(name, []).append(value)


def timed(name, fn):
    start = time.monotonic()
    value = fn()
    sample(name, (time.monotonic() - start) * 1000)
    return value


class MeasuredSandbox(Sandbox):
    def _request(self, method, path="", data=None, **options):
        if path.endswith("/events") or path.startswith("/files"):
            return super()._request(method, path, data, **options)
        with controls:
            return super()._request(method, path, data, **options)

    def _post_once(self, path, data, key):
        if path:
            return super()._post_once(path, data, key)
        post = super()._post_once
        return timed("create_accepted_ms", lambda: post(path, data, key))


def footprint(phase):
    # Account for any Docker CLI helpers separately from the controller.
    pid = int(os.environ["KITEBOX_TEST_PID"])
    rows = subprocess.check_output(["ps", "-axo", "pid=,ppid=,rss=,comm="], text=True, errors="replace")
    children = []
    for row in rows.splitlines():
        fields = row.split(maxsplit=3)
        if len(fields) != 4 or not fields[0].isdigit():
            continue
        child, parent, rss, name = fields
        if int(child) == pid:
            sample(phase + "_controller_rss_mib", int(rss) / 1024)
        elif int(parent) == pid and os.path.basename(name) == "docker":
            children.append(int(rss))
    sample(phase + "_docker_processes", len(children))
    sample(phase + "_docker_rss_mib", sum(children) / 1024)


def wait_all(tasks):
    # A secondary barrier cancellation must not hide the original error.
    errors = [exc for task in tasks if (exc := task.exception())]
    if errors:
        raise next((e for e in errors if not isinstance(e, BrokenBarrierError)), errors[0])


def worker(ready, start, finished, hold_open):
    box = None
    try:
        box = timed("create_ready_ms", lambda: MeasuredSandbox.create("long", ttl_seconds=600))

        def memory():
            return int(box.run(["cat", "/sys/fs/cgroup/memory.current"]).stdout) / (1 << 20)

        def execute(index):
            start.wait(timeout=90)
            for i in range(index, commands, streams):
                hold = hold_open and i == index
                began = time.monotonic()
                try:
                    if hold:
                        job = box.start(["sh", "-c", "printf ok; cat"], interactive=True, timeout_seconds=120)
                    else:
                        job = box.start(["sh", "-c", "printf ok"])
                    it = job.events(retries=0)
                    event = next(it)
                    sample("first_stdout_ms", (time.monotonic() - began) * 1000)
                    assert event.stream == "stdout" and event.data == b"ok", event
                    if hold:
                        # All streams must have delivered data before any can finish.
                        start.wait(timeout=90)
                        job.write(eof=True)
                    assert list(it)[-1].result["exit_code"] == 0
                except BaseException:
                    start.abort()
                    raise

        sample("initial_cgroup_mib", memory())
        ready.wait(timeout=90)
        with ThreadPoolExecutor(streams) as pool:
            wait_all([pool.submit(execute, i) for i in range(streams)])
        with transfers, ThreadPoolExecutor(1) as upload:
            sleeper = box.start(["sleep", "30"], timeout_seconds=35)
            pending = upload.submit(timed, "upload_ms", lambda: box.write_file("sample", payload))
            renewed = timed("renew_ms", lambda: box.renew(700))
            assert renewed["state"] == "Ready" and renewed["expires_at"] > time.time() + 600
            since = time.monotonic()
            timed("cancel_ms", sleeper.cancel)
            assert sleeper.wait().state == "canceled"
            sample("cancel_exit_ms", (time.monotonic() - since) * 1000)
            pending.result()
            assert box.read_file("sample") == payload
            box.remove_file("sample")
        sample("final_cgroup_mib", memory())
        finished.wait(timeout=120)
    except BaseException:
        for barrier in (ready, start, finished):
            barrier.abort()
        raise
    finally:
        if box is not None:
            timed("close_ms", box.close)


def summary(values):
    ordered = sorted(values)
    return {"samples": len(ordered), "mean": round(sum(ordered) / len(ordered), 2),
            **{f"p{p}": round(ordered[math.ceil(len(ordered)*p/100)-1], 2) for p in (50, 95, 99)}}


def run(count=rounds, *, hold_open=False):
    samples.clear()
    with ThreadPoolExecutor(concurrency) as workers:
        for _ in range(count):
            ready = Barrier(concurrency, action=lambda: footprint("idle"))
            start = Barrier(concurrency * streams)
            finished = Barrier(concurrency, action=lambda: footprint("loaded"))
            tasks = [workers.submit(worker, ready, start, finished, hold_open) for _ in range(concurrency)]
            wait_all(tasks)
            footprint("closed")
    return {k: summary(v) for k, v in samples.items()}


if __name__ == "__main__":
    print(json.dumps({**workload, "rounds": rounds, "metrics": run()}, indent=2))
