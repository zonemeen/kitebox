"""Repeated Docker workloads on one controller. Keep only bounded summaries."""
import os
import subprocess
import time
from pathlib import Path
from statistics import median

import benchmark
from local import resources, save_report


def descriptors(pid):
    directory = Path("/proc") / pid / "fd"
    if directory.is_dir():
        return len(os.listdir(directory))
    rows = subprocess.check_output(["lsof", "-nP", "-p", pid, "-Ff"], text=True, timeout=10)
    count = sum(row.startswith("f") and row[1:].isdigit() for row in rows.splitlines())
    if not count:
        raise RuntimeError("Cannot measure controller file descriptors")
    return count


def record(stats, value):
    # Skip two warm-up rounds, then compare disjoint five-round windows.
    stats["samples"] = stats.get("samples", 0) + 1
    stats["peak"] = max(stats.get("peak", 0), value)
    stats["recent"] = (stats.get("recent", []) + [value])[-5:]
    if stats["samples"] == 7:
        stats["baseline"] = median(stats["recent"])
    if stats["samples"] >= 12:
        stats["growth"] = round(median(stats["recent"]) - stats["baseline"], 2)


def run(report, env, output):
    if "KB_ROUNDS" in env and "KB_SOAK_SECONDS" in env:
        raise ValueError("Choose KB_ROUNDS or KB_SOAK_SECONDS")
    rounds = benchmark.rounds if "KB_ROUNDS" in env else None
    seconds = None if rounds else int(env.get("KB_SOAK_SECONDS", "21600"))
    interval = int(env.get("KB_SOAK_INTERVAL", "30" if seconds and seconds >= 60 else "0"))
    if interval < 0 or (seconds is not None and not 0 <= interval < seconds):
        raise ValueError("Use a positive duration and a shorter, nonnegative interval")
    report["workload"].update(rounds=rounds, seconds=seconds, interval_seconds=interval)
    stats = report["metrics"]
    rss, fds = {}, {}
    stats.update(closed_rss_mib=rss, closed_fds=fds, rounds_completed=0, boxes=0, commands=0,
                 uploads=0, worst_round_p95={})
    began = time.monotonic()
    while True:
        start = time.monotonic()
        metrics = benchmark.run(1, hold_open=True)
        stats["simultaneous_streams"] = benchmark.concurrency * benchmark.streams
        report["remaining"] = resources(env["KITEBOX_DB"])
        assert not any(report["remaining"].values()), report["remaining"]
        assert metrics["closed_docker_processes"]["p95"] == 0, "Docker CLI child left after close"
        record(rss, metrics["closed_controller_rss_mib"]["p95"])
        record(fds, descriptors(env["KITEBOX_TEST_PID"]))
        stats["rounds_completed"] += 1
        stats["boxes"] += metrics["close_ms"]["samples"]
        stats["commands"] += metrics["first_stdout_ms"]["samples"]
        stats["uploads"] += metrics["upload_ms"]["samples"]
        for name in ("create_ready_ms", "first_stdout_ms", "renew_ms", "cancel_ms", "close_ms"):
            worst = stats["worst_round_p95"]
            worst[name] = max(worst.get(name, 0), metrics[name]["p95"])
        stats["elapsed_seconds"] = round(time.monotonic() - began, 2)
        stats["growth_check"] = "measured" if "growth" in fds else "insufficient_samples"
        print(f'Round {stats["rounds_completed"]}: {stats["boxes"]} boxes, {stats["commands"]} commands, '
              f'closed RSS {rss["recent"][-1]} MiB, {fds["recent"][-1]} FDs', flush=True)
        save_report(output, report)
        if fds.get("growth", 0) > 8:
            raise AssertionError(f'Controller retained {fds["growth"]} additional file descriptors')
        if rounds and stats["rounds_completed"] >= rounds:
            break
        wake = start + interval
        if seconds:
            wake = min(wake, began + seconds)
        time.sleep(max(0, wake - time.monotonic()))
        if seconds and time.monotonic() - began >= seconds:
            break
    stats["elapsed_seconds"] = round(time.monotonic() - began, 2)
    if rss.get("growth", 0) > 32:
        report["warnings"].append(f'Controller RSS after close grew by {rss["growth"]} MiB')
