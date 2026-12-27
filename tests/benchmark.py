"""Concurrent cached-image Docker benchmark. Invoke with make bench."""
import json
import math
import os
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

from kitebox import Sandbox

concurrency = int(os.environ.get("KB_CONCURRENCY", 4))
rounds = int(os.environ.get("KB_ROUNDS", 3))
commands = int(os.environ.get("KB_COMMANDS", 10))
if not (1 <= concurrency <= 64 and rounds >= 1 and 1 <= commands <= 4093):
    raise ValueError("expected 1–64 workers, positive rounds and 1–4093 commands")
samples = {}


def sample(name, value):
    samples.setdefault(name, []).append(value)


def timed(name, fn):
    start = time.monotonic()
    value = fn()
    sample(name, (time.monotonic() - start) * 1000)
    return value


def worker(barrier):
    box = timed("create_ready_ms", lambda: Sandbox.create("long", ttl_seconds=600))
    try:
        barrier.wait(timeout=60)
        def memory():
            return int(box.run(["cat", "/sys/fs/cgroup/memory.current"]).stdout) / (1 << 20)
        sample("initial_cgroup_mib", memory())
        for _ in range(commands):
            start = time.monotonic()
            job = box.start(["sh", "-c", "printf ok"])
            it = job.events()
            event = next(it)
            sample("first_stdout_ms", (time.monotonic() - start) * 1000)
            assert event.data == b"ok" and list(it)[-1].result["exit_code"] == 0
        sleeper = box.start(["sleep", "30"], timeout_seconds=35)
        with ThreadPoolExecutor(1) as upload:
            pending = upload.submit(box.write_file, "sample", bytes(1 << 20))
            timed("renew_ms", lambda: box.renew(700))
            timed("cancel_ms", sleeper.cancel)
            assert sleeper.wait().state == "canceled"
            pending.result()
        assert box.read_file("sample") == bytes(1 << 20)
        box.remove_file("sample")
        sample("final_cgroup_mib", memory())
    finally:
        timed("close_ms", box.close)


def summary(values):
    ordered = sorted(values)
    return {"samples": len(ordered), **{f"p{p}": round(ordered[math.ceil(len(ordered)*p/100)-1], 2)
                                       for p in (50, 95, 99)}}


with ThreadPoolExecutor(concurrency) as workers:
    for _ in range(rounds):
        barrier = Barrier(concurrency)
        tasks = [workers.submit(worker, barrier) for _ in range(concurrency)]
        for task in tasks:
            task.result()
        sample("controller_rss_mib", int(subprocess.check_output(
            ["ps", "-o", "rss=", "-p", os.environ["KITEBOX_TEST_PID"]])) / 1024)

print(json.dumps({"concurrency": concurrency, "rounds": rounds,
                  "metrics": {k: summary(v) for k, v in samples.items()}}, indent=2))
