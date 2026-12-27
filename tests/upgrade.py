"""Upgrade a live v0.1.0 sandbox, then use both old SDKs on a new Runner."""
import json
import shutil
import sqlite3
import subprocess
import sys
from pathlib import Path
from urllib.error import HTTPError

from kitebox import Sandbox
from local import controller, fixture

old = Path(sys.argv[1]).resolve()
with fixture() as (path, env):
    options = dict(base_url=env["KITEBOX_URL"], token=env["KITEBOX_TOKEN"])
    current = path.read_text()
    legacy = json.loads(current)
    legacy["runner"] = str(old / "bin/kitebox-runner")
    profiles = legacy["tenants"][0]["profiles"]
    legacy["tenants"][0]["profiles"] = {"python": profiles["python"]}
    path.write_text(json.dumps(legacy))
    cmd = ["sh", "-c", "echo once >>marker; echo started; sleep 2; echo finished"]
    with controller(path, env, old / "bin/kiteboxd"):
        box = Sandbox.create(**options, workspace="saved", idempotency_key="old")
        volume = box.info()["workspace_id"]
        job = box.start(cmd, idempotency_key="once")
        cursor = next(job.events())
        assert cursor.data == b"started\n"

    backup = path.parent / "backup.db"
    with sqlite3.connect(env["KITEBOX_DB"]) as src, sqlite3.connect(backup) as dst:
        src.backup(dst)
        assert dst.execute("PRAGMA integrity_check").fetchone() == ("ok",)
    src.close()
    dst.close()
    path.write_text(current)
    # Rehearse a rollback before admitting new work or changing the lease.
    with controller(path, env):
        assert box.info()["workspace_id"] == volume
    restored = path.parent / "restored.db"
    shutil.copyfile(backup, restored)
    env["KITEBOX_DB"] = str(restored)
    path.write_text(json.dumps(legacy))
    with controller(path, env, old / "bin/kiteboxd"):
        assert box.info()["workspace_id"] == volume
        assert box.start(cmd, idempotency_key="once").id == job.id
        assert box.read_file("marker") == b"once\n"
    print("Verified SQLite restore and v0.1.0 rollback before reopening writes")
    path.write_text(current)
    with controller(path, env):
        try:
            assert Sandbox.create(**options, workspace="saved", idempotency_key="old").id == box.id
            assert box.start(cmd, idempotency_key="once").id == job.id
            tail = list(box.execution(job.id).events(after=cursor.seq))
            assert b"".join(e.data for e in tail) == b"finished\n" and tail[-1].result["exit_code"] == 0
            assert box.read_file("marker") == b"once\n"
            assert box.renew(400)["state"] == "Ready"
            assert box.run(["true"]).exit_code == 0
            try:
                box.run(["true"], interactive=True)
            except HTTPError as exc:
                assert exc.code == 409, exc
            else:
                raise AssertionError("Legacy Runner silently ignored interactive mode")
        finally:
            box.close()
        try:
            with Sandbox.create(**options, workspace="saved") as fresh:
                assert fresh.info()["workspace_id"] == volume
                assert fresh.run(["cat", "marker"], cwd=".").stdout == "once\n"
        finally:
            box.release_workspace()
        print("Verified v0.1.0 upgrade, idempotency, live Runner, cursor, workspace and capability checks")
        legacy_env = dict(env, PYTHONPATH=str(old / "sdk/python"),
                          KITEBOX_SDK_MODULE=(old / "sdk/typescript/dist/index.js").as_uri())
        subprocess.run(["sh", "tests/sdk.sh"], env=legacy_env, check=True, timeout=120)
        print("Verified v0.1.0 Python and TypeScript clients on the new controller")
