"""Exercise the optional proxy with a real restricted sandbox."""
import os

from kitebox import Sandbox

with Sandbox.create("packages", ttl_seconds=60) as box:
    result = box.run_code("""
import errno, os, socket, time, urllib.parse

proxy = urllib.parse.urlparse(os.environ["HTTPS_PROXY"])
assert proxy.geturl() == os.environ["https_proxy"]
with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
    try:
        sock.connect(("192.0.2.1", 443))
    except OSError as exc:
        assert exc.errno in (errno.ENETUNREACH, errno.EHOSTUNREACH)
    else:
        raise AssertionError("Unexpected external route")
def connect(name):
    for attempt in range(30):
        try:
            conn = socket.create_connection((proxy.hostname, proxy.port), timeout=10)
            break
        except OSError:
            if attempt == 29:
                raise
            time.sleep(0.2)
    with conn:
        conn.sendall(f"CONNECT {name} HTTP/1.1\\r\\nHost: {name}\\r\\n\\r\\n".encode())
        reply = conn.makefile("rb")
        status = reply.readline().split()[1]
        if status == b"200":
            while reply.readline().strip():
                pass
            conn.sendall(b"hello")
            assert reply.read(5) == b"hello"
        return status

assert connect("example.invalid:443") == b"403"
assert connect("packages.test:80") == b"403"
code = connect("packages.test:443")
assert code == b"200", code
""")
    assert result.exit_code == 0, (result.state, result.stderr)
    print("Verified an isolated bridge, blocked destinations and HTTPS proxy admission")
    if os.getenv("KB_TEST_PUBLIC_EGRESS") == "1":
        result = box.run_code("""
from urllib.request import Request, urlopen
with urlopen(Request("https://pypi.org/pypi/pip/json", method="HEAD"), timeout=15) as response:
    assert response.status == 200 and response.headers.get_content_type() == "application/json"
""")
        assert result.exit_code == 0, (result.state, result.stderr)
        print("Verified HTTPS to pypi.org through the allowlisted proxy")
try:
    unexpected = Sandbox.create("badproxy", ttl_seconds=10)
except RuntimeError as exc:
    assert "isolation_failed" in str(exc), exc
else:
    unexpected.close()
    raise AssertionError("Accepted a non-internal bridge")
