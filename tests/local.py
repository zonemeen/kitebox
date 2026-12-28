"""Start an isolated local controller for SDK or benchmark tests. No user DB."""
import json
import os
import secrets
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from contextlib import closing, contextmanager
from pathlib import Path
from urllib.request import urlopen


@contextmanager
def fixture(mode=''):
    config = json.loads(Path("kitebox.json").read_text())
    tenant = config["tenants"][0]
    tenant["workspace_limit"] = 2
    tenant["limit"] = max(4, int(os.getenv("KB_CONCURRENCY", "4")))
    tenant["profiles"]["tiny"] = dict(tenant["profiles"]["python"], execution_limit=2)
    tenant["profiles"]["long"] = dict(tenant["profiles"]["python"], execution_limit=4096)
    if mode == "eval":
        config["tenants"].append(dict(tenant, name="other", token_env="KB_OTHER_TOKEN"))
    if mode == "egress":
        network = os.environ["KB_TEST_NETWORK"]
        tenant["profiles"]["packages"] = dict(tenant["profiles"]["python"], network=network,
                                             https_proxy=f"http://{network}-proxy:3128")
        tenant["profiles"]["badproxy"] = dict(tenant["profiles"]["packages"], network=network + "-uplink")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        config["listen"] = f"127.0.0.1:{sock.getsockname()[1]}"
    url = "http://" + config["listen"]
    binaries = Path(os.getenv("KITEBOX_BIN", "bin")).resolve()
    config["runner"] = str(binaries / "kitebox-runner")
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "config.json"
        path.write_text(json.dumps(config))
        env = dict(os.environ, KITEBOX_TOKEN=secrets.token_hex(32), KITEBOX_URL=url,
                   KITEBOX_DB=directory + "/state.db", PYTHONPATH=str(Path("sdk/python").resolve()),
                   KITEBOX_SDK_MODULE="./dist/index.js")
        if mode == "eval":
            env["KB_OTHER_TOKEN"] = secrets.token_hex(32)
        yield path, env


@contextmanager
def controller(path, env, binary=None, *, stderr=None):
    binary = binary or Path(os.getenv("KITEBOX_BIN", "bin")).resolve() / "kiteboxd"
    url = env["KITEBOX_URL"]
    with subprocess.Popen([binary, "-config", path], env=env, stderr=stderr) as server:
        env["KITEBOX_TEST_PID"] = str(server.pid)
        try:
            for _ in range(100):
                if server.poll() is not None:
                    raise RuntimeError("Controller stopped")
                try:
                    with urlopen(url + "/readyz", timeout=2):
                        break
                except OSError:
                    time.sleep(0.1)
            else:
                raise TimeoutError("Controller never became ready")
            yield server
        finally:
            server.terminate()
            server.wait(timeout=15)


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True, timeout=30).strip()


def save_report(output, report):
    # Readers can inspect a long run without seeing partially written JSON.
    with tempfile.NamedTemporaryFile(mode="w", dir=output.parent, delete=False) as stream:
        json.dump(report, stream, indent=2)
        stream.write("\n")
    Path(stream.name).replace(output)


def resources(db):
    # Only count resources belonging to this run. Other controllers can share Docker.
    with closing(sqlite3.connect(db)) as conn:
        live = conn.execute("SELECT count(*) FROM boxes WHERE state <> 'Terminated'").fetchone()[0]
        workspaces = conn.execute("SELECT count(*) FROM workspaces").fetchone()[0]
        names = docker("ps", "-a", "--filter", "name=kitebox-", "--format", "{{.Names}}").splitlines()
        volumes = docker("volume", "ls", "--filter", "name=kitebox-", "-q").splitlines()
        containers = sum(1 for name in names if conn.execute("SELECT 1 FROM boxes WHERE id=?",
                         (name.removeprefix("kitebox-"),)).fetchone())
        disks = sum(1 for name in volumes if conn.execute("SELECT 1 FROM boxes WHERE volume=?",
                    (name.removeprefix("kitebox-"),)).fetchone())
    return dict(active_boxes=live, workspaces=workspaces, containers=containers, volumes=disks)


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else ""
    with fixture(mode) as (path, env), controller(path, env):
        if mode == "egress":
            subprocess.run([sys.executable, "tests/egress.py"], env=env, check=True, timeout=90)
        elif mode == "bench":
            subprocess.run([sys.executable, "tests/benchmark.py"], env=env, check=True)
        else:
            for cmd in (["sh", "tests/sdk.sh"], [sys.executable, "tests/sdk_extended.py"], [sys.executable, "tests/disconnect.py"],
                        ["pnpm", "--dir", "sdk/typescript", "exec", "node", "../../tests/sdk_extended.mjs"]):
                subprocess.run(cmd, env=env, check=True, timeout=150)


if __name__ == "__main__":
    main()
