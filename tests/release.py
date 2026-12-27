"""Install local release packages in a private home and exercise both SDKs."""
import json
import os
import re
import signal
import sqlite3
import subprocess
import sys
import time
from contextlib import contextmanager
from pathlib import Path
from urllib.request import urlopen

from local import fixture

dist, version = Path(sys.argv[1]).resolve(), sys.argv[2]
subprocess.run(["shasum", "-a", "256", "-c", "SHA256SUMS"], cwd=dist, check=True)


@contextmanager
def install(env):
    output = subprocess.check_output(["sh", "install.sh"], env=env, text=True, timeout=90)
    pid = int(re.search(r"Stop it with kill (\d+)", output)[1])
    try:
        yield
    finally:
        os.kill(pid, signal.SIGTERM)
        for _ in range(100):
            try:
                urlopen(env["KITEBOX_URL"] + "/readyz", timeout=1).close()
            except OSError:
                break
            time.sleep(0.1)
        else:
            raise TimeoutError("Controller did not stop")


with fixture() as (path, env):
    home = path.parent
    target = home / ".kitebox"
    target.mkdir()
    config = json.loads(path.read_text())
    config.pop("runner")
    settings = json.dumps(config)
    (target / "kitebox.json").write_text(settings)
    installer = dict(env, HOME=str(home), KITEBOX_RELEASE_DIR=str(dist),
                     DOCKER_CONFIG=os.getenv("DOCKER_CONFIG", str(Path.home() / ".docker")))

    # Use only the packaged clients, independent of source or editable installs.
    subprocess.run(["uv", "venv", "--python", sys.executable, home / "venv"], check=True)
    vbin = home / "venv/bin"
    subprocess.run(["uv", "pip", "install", "--no-index", "--python", vbin / "python",
                    dist / f"kitebox-{version}-py3-none-any.whl"], check=True)
    manager = json.loads(Path("sdk/typescript/package.json").read_text())["packageManager"]
    (home / "package.json").write_text(json.dumps({"private": True, "packageManager": manager}))
    subprocess.run(["pnpm", "--dir", home, "add", "--offline", "--ignore-scripts",
                    dist / f"kitebox-sdk-{version}.tgz"], check=True)
    env.update(PYTHONPATH="", PATH=f"{vbin}:{env['PATH']}",
               KITEBOX_SDK_MODULE=(home / "node_modules/@kitebox/sdk/dist/index.js").as_uri())
    with install(installer):
        env["KITEBOX_TOKEN"] = (target / "token").read_text().strip()
        assert subprocess.check_output([target / "bin/kiteboxd", "--version"], text=True).strip() == version
        subprocess.run(["sh", "tests/sdk.sh"], env=env, check=True, timeout=120)
    bad = home / "corrupted"
    bad.mkdir()
    (bad / "SHA256SUMS").write_bytes((dist / "SHA256SUMS").read_bytes())
    for archive in dist.glob("*.tar.gz"):
        (bad / archive.name).write_bytes(b"truncated")
    check = subprocess.run(["sh", "install.sh"], env=dict(installer, KITEBOX_RELEASE_DIR=str(bad)),
                           capture_output=True, timeout=15)
    assert check.returncode and b"SHA-256 verification failed" in check.stderr
    assert not list(target.glob("backup.*"))
    with install(installer):
        assert (target / "token").read_text().strip() == env["KITEBOX_TOKEN"]
        assert (target / "kitebox.json").read_text() == settings
        backup, = target.glob("backup.*/state.db")
        for db in (backup, target / "state.db"):
            with sqlite3.connect(db) as conn:
                assert conn.execute("SELECT count(*) FROM boxes WHERE state='Terminated'").fetchone() == (2,)
            conn.close()
    print("Verified packaged clients, controller, Runner, SQLite backup, token and settings")
