"""Exercise the hosted controller on a local Docker engine with runsc installed."""

import json
import os
import secrets
import socket
import subprocess
import tempfile
import time
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from kitebox import Sandbox


def expect_http(code, operation):
    try:
        operation()
    except HTTPError as error:
        assert error.code == code, (error.code, error.read())
        if code == 429:
            assert json.load(error)["error"] == "quota_exceeded"
        return
    raise AssertionError(f"Expected HTTP {code}")


def exercise(url, alice, bob):
    def create(token):
        return Sandbox.create(base_url=url, token=token, ttl_seconds=120)

    with create(alice) as first, create(alice) as second:
        # The sample's resource budget fits two boxes, below its count limit of three.
        expect_http(429, lambda: create(alice))
        with create(bob) as other:
            first.write_file("private", b"only alice")
            assert all(item["id"] != first.id for item in Sandbox.list(base_url=url, token=bob))
            assert not other.list_files()
            path = f"{url}/v1/sandboxes/{first.id}"
            expect_http(404, lambda: urlopen(Request(path, headers={"Authorization": "Bearer " + bob})))
            expect_http(404, lambda: urlopen(Request(path + "/files?path=private", headers={"Authorization": "Bearer " + bob})))
            expect_http(404, lambda: urlopen(Request(path, method="DELETE", headers={"Authorization": "Bearer " + bob})))
            assert first.read_file("private") == b"only alice"
            port = Request(path + "/ports/4500/", headers={"Authorization": "Bearer " + alice})
            expect_http(404, lambda: urlopen(port))
            assert other.run_code("print(42)").stdout == "42\n"
        info = json.loads(subprocess.check_output(["docker", "inspect", "kitebox-" + first.id]))[0]
        host = info["HostConfig"]
        assert host["Runtime"] == "runsc" and host["NetworkMode"] == "none"
        assert list(info["NetworkSettings"]["Networks"]) == ["none"] and not host["PortBindings"]
        assert host["NanoCpus"] == 1_000_000_000 and host["Memory"] == 256 << 20
        assert host["PidsLimit"] == 128 and host["ReadonlyRootfs"] and not host["Privileged"]
        assert host["MemorySwap"] == host["Memory"] and host["CapDrop"] == ["ALL"] and not host["CapAdd"]
        assert [(mount["Destination"], mount["RW"]) for mount in info["Mounts"]] == [("/kitebox-runner", False)]
        result = first.run_code("""
import errno, os, socket
assert os.uname().release.endswith('-gvisor') and os.getuid() != 0
assert "KITEBOX_TOKEN" not in os.environ and not os.path.exists("/var/run/docker.sock")
assert [name for _, name in socket.if_nameindex()] == ['lo']
for path, mib in [('/work', 64), ('/tmp', 32)]:
    fs = os.statvfs(path)
    assert fs.f_blocks * fs.f_frsize == mib << 20
# A UDP route lookup sends no data. Use the documentation address range.
with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
    try:
        sock.connect(('192.0.2.1', 443))
    except OSError as error:
        assert error.errno in (errno.ENETUNREACH, errno.EHOSTUNREACH)
    else:
        raise AssertionError('unexpected external route')
print(os.uname().release)
""")
        assert result.exit_code == 0, (result.state, result.stderr)
        print("Verified", result.stdout.strip(), "with loopback only and bounded resources")
        assert second.id != first.id
    with create(alice) as replacement:
        assert replacement.id not in (first.id, second.id)
    print("Verified tenant separation, quota rejection and release")


def main():
    if not __debug__:
        raise RuntimeError("Run with Python assertions enabled")
    config = json.loads(Path("deploy/hosted.json").read_text())
    binaries = Path(os.getenv("KITEBOX_BIN", "bin")).resolve()
    config["runner"] = str(binaries / "kitebox-runner")
    config["tenants"].append(dict(config["tenants"][0], name="other", token_env="OTHER_TOKEN"))
    alice, bob = secrets.token_hex(32), secrets.token_hex(32)
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        config["listen"] = f"127.0.0.1:{listener.getsockname()[1]}"
    url = "http://" + config["listen"]
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "config.json"
        path.write_text(json.dumps(config))
        env = dict(os.environ, KITEBOX_TOKEN=alice, OTHER_TOKEN=bob, KITEBOX_DB=tmp + "/state.db")
        with subprocess.Popen([binaries / "kiteboxd", "-config", path], env=env) as server:
            try:
                for _ in range(350):
                    if server.poll() is not None:
                        raise RuntimeError("Hosted controller failed its startup checks")
                    try:
                        with urlopen(url + "/readyz", timeout=2):
                            break
                    except OSError:
                        time.sleep(0.1)
                else:
                    raise TimeoutError("Controller never became ready")
                exercise(url, alice, bob)
            finally:
                server.terminate()
                server.wait(timeout=15)


if __name__ == "__main__":
    main()
