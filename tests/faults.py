"""Exercise abrupt loss of a controller, then of a disposable Docker sandbox."""
import subprocess
import time

from kitebox import Sandbox
from local import controller, fixture


def wait_for_loss(box):
    deadline = time.monotonic() + 35
    while time.monotonic() < deadline:
        state = box.info()
        if state["state"] == "Terminated":
            assert state["reason"] == "instance_lost", state
            return
        time.sleep(0.25)
    raise AssertionError(f"Lost container still reserved: {state}")


def exercise(path, env):
    options = dict(base_url=env["KITEBOX_URL"], token=env["KITEBOX_TOKEN"])
    with controller(path, env) as first:
        box = Sandbox.create(**options, ttl_seconds=120)
        cmd = ["sh", "-c", "echo once >>marker; echo ready; cat"]
        job = box.start(cmd, interactive=True, idempotency_key="once", timeout_seconds=60)
        prefix = next(job.events())
        assert prefix.data == b"ready\n"
        assert box.pause()["state"] == "Paused"
        first.kill()
        first.wait(timeout=5)
    with controller(path, env):
        try:
            recovered = Sandbox.connect(box.id, **options)
            assert recovered.info()["state"] == "Paused"
            assert recovered.start(cmd, interactive=True, idempotency_key="once", timeout_seconds=60).id == job.id
            assert recovered.resume()["state"] == "Ready"
            job = recovered.execution(job.id)
            job.write("tail", eof=True)
            tail = list(job.events(after=prefix.seq))
            assert b"".join(e.data for e in tail) == b"tail" and tail[-1].result["exit_code"] == 0
            assert recovered.read_file("marker") == b"once\n"
            print("Verified SIGKILL recovery, paused state, cursor and exactly one side effect")

            lost = recovered.start(["sh", "-c", "echo live; sleep 60"], timeout_seconds=90)
            assert next(lost.events()).data == b"live\n"
            subprocess.run(["docker", "kill", "kitebox-" + recovered.id], check=True, timeout=10)
            wait_for_loss(recovered)
            result = lost.wait()
            assert result.state == "unknown" and result.output_truncated
            assert recovered.execution(job.id).status()["exit_code"] == 0
            print("Verified lost runtime cleanup, preserved results and unknown unfinished execution")
        finally:
            box.close()


if __name__ == "__main__":
    with fixture() as (path, env):
        exercise(path, env)
