"""Run via make test-sdk against an isolated local controller."""
import os
import tempfile
import time
from pathlib import Path
from urllib.error import HTTPError

from kitebox import Sandbox, SandboxPool


def expect(code, operation):
    try:
        operation()
    except HTTPError as exc:
        assert exc.code == code, exc
        return
    raise AssertionError(f"expected {code}")


with Sandbox.create(idempotency_key="create", workspace="example") as box:
    attached, = Sandbox.list_workspaces()
    assert attached["state"] == "attached" and attached["workspace_id"] == box.info()["workspace_id"]
    expect(409, lambda: Sandbox.delete_workspace("example", attached["workspace_id"]))
    assert any(info["id"] == box.id for info in Sandbox.list(limit=100))
    assert f'sandbox="{box.id}"' in Sandbox.metrics()
    assert not Sandbox.list(offset=100)
    assert box.port_url(4500) == f'{os.environ["KITEBOX_URL"]}/v1/sandboxes/{box.id}/ports/4500/'
    assert box.id == Sandbox.create(idempotency_key="create", workspace="example").id
    other = Sandbox.connect(box.id)
    assert other.renew(600)["expires_at"] > time.time() + 500
    box.write_file("sub/test", b"t")
    assert box.list_files("sub")[0]["name"] == "test"
    result = other.run(["sh", "-c", 'cat test; printf "%s" "$X"; cat'], cwd="sub",
                       env={"X": "est"}, stdin="!", idempotency_key="cmd")
    assert result.stdout == "test!" and not result.output_truncated, result
    assert box.run(["sh", "-c", "mkdir bin && ln -s /bin/echo bin/say"], cwd="sub").exit_code == 0
    assert box.run(["say", "ok"], cwd="sub", env={"PATH": "bin"}).stdout == "ok\n"
    assert box.run(["sh", "-c", "true"], env={"PATH": "/missing"}).state == "failed"
    assert box.run(["sh", "-c", "rm bin/say && rmdir bin"], cwd="sub").exit_code == 0
    prefix = box.run(["sh", "-c", "printf abcd; printf 1234 >&2"], max_output_bytes=5)
    assert prefix.output_truncated and len(prefix.stdout + prefix.stderr) == 5 and prefix.exit_code == 0
    expect(409, lambda: other.start(["true"], idempotency_key="cmd"))
    expect(400, lambda: other.start(["true"], cwd="../"))
    box.remove_file("sub/test")

    command = ["sh", "-c", "head -c 1048576 /dev/zero; echo done >> marker; exit 7"]
    job = box.start(command, idempotency_key="big")
    for _ in range(100):
        if job.status()["state"] == "exited":
            break
        time.sleep(0.02)
    assert next(job.events()).stream == "gap"
    result = other.execution(job.id).wait(max_output_bytes=1000)
    assert result.exit_code == 7 and result.output_truncated and len(result.stdout) <= 1000, result
    assert box.start(command, idempotency_key="big").id == job.id
    assert box.read_file("marker") == b"done\n"
    print("Verified bounded output, exit status, idempotency and attachment")

    job = box.start(["sh", "-c", "echo start; cat"], interactive=True)
    it = job.events()
    first = next(it)
    it.close()
    assert first.data == b"start\n"
    other.execution(job.id).write(b"tail", eof=True)
    events = list(job.events(after=first.seq))
    assert b"".join(e.data for e in events) == b"tail" and events[-1].result["exit_code"] == 0
    assert list(job.events(after=events[-1].seq)) == []
    assert job.wait().stdout == "start\ntail"
    expect(409, lambda: job.write("late"))
    term = box.start(["sh", "-c", "read line; stty size; echo got-$line"], pty=True)
    term.resize(36, 96)
    term.write("abc\n")
    result = term.wait()
    assert "36 96" in result.stdout and "got-abc" in result.stdout, result
    # A detached child holding the terminal must not delay the parent's result.
    term = box.start(["python", "-c", "import subprocess; input(); "
                      "subprocess.Popen(['sleep', '6'], start_new_session=True); print('finished')"],
                     pty=True, timeout_seconds=4)
    term.resize(30, 90)
    term.write("go\n")
    result = term.wait()
    assert result.exit_code == 0 and "finished" in result.stdout, result
    print("Verified live input, terminal resize and cursor resume")

    expiring = box.start(["sh", "-c", "echo ready; sleep 10"], timeout_seconds=2)
    assert next(expiring.events()).data == b"ready\n"
    job = box.start(["sh", "-c", "echo started; sleep 1; echo finished"])
    assert next(job.events()).stream == "stdout"
    assert box.pause()["state"] == "Paused"
    expect(409, lambda: box.start(["true"]))
    expect(409, box.list_files)
    assert expiring.wait().state == "timed_out"
    assert job.status()["state"] == "running"
    assert other.renew(650)["state"] == "Paused"
    assert other.resume()["state"] == "Ready"
    assert job.wait().stdout == "started\nfinished\n"
    sleepy = box.start(["sleep", "10"])
    sleepy.cancel()
    assert sleepy.wait().state == "canceled"

    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        (root / "src").mkdir()
        (root / "src" / "x").write_bytes(b"hi\x00")
        box.upload_dir(root / "src", "project")
        box.download_dir(root / "out", "project")
        assert (root / "out" / "x").read_bytes() == b"hi\x00"
        with box.clone() as clone:
            assert clone.read_file("project/x") == b"hi\x00"
            clone.write_file("project/x", b"new")
            assert box.read_file("project/x") == b"hi\x00"
            assert clone.run(["ln", "-s", "x", "project/link"]).exit_code == 0
            try:
                clone.snapshot()
            except ValueError as exc:
                assert "special files" in str(exc)
            else:
                raise AssertionError("Snapshot accepted a symlink")
    print("Verified pause, resume, cancellation and file snapshots")

assert other.execution(job.id).wait().exit_code == 0
assert other.execution(job.id).wait().output_truncated
with Sandbox.create(workspace="example") as again:
    assert again.read_file("marker") == b"done\n"
idle, = Sandbox.list_workspaces(limit=1)
assert idle["state"] == "idle" and idle["idle_since"] > 0 and "expires_at" not in idle
Sandbox.delete_workspace(idle["name"], idle["workspace_id"])
again.release_workspace()
assert not Sandbox.list_workspaces()

with Sandbox.create(profile="tiny") as small:
    assert small.budget() == {"executions_remaining": 2, "execution_limit": 2}
    for _ in range(2):
        assert small.run(["true"]).exit_code == 0
    assert small.budget()["executions_remaining"] == 0
    rejected = small.run(["true"], idempotency_key="full")
    assert rejected.state == "rejected" and rejected.reason == "execution_limit"
    assert small.run(["true"], idempotency_key="full") == rejected

with SandboxPool(1) as pool:
    with pool.take() as first_box:
        first_box.write_file("private", b"1")
    pool.fill()
    with pool.take() as second_box:
        assert first_box.id != second_box.id and not second_box.list_files()
print("Verified workspace lifecycle, execution budget and single-use pool")
