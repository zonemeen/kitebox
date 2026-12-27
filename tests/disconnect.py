"""Drop one committed Start response and cut SSE after the first event."""
import os
import subprocess
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.request import Request, urlopen

from kitebox import Sandbox


class Disconnect(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def forward(self):
        body = self.rfile.read(int(self.headers["Content-Length"])) if self.command == "POST" else None
        headers = {k: self.headers[k] for k in ["Authorization", "Idempotency-Key", "Last-Event-ID",
                                              "Content-Type"] if k in self.headers}
        req = Request(os.environ["KITEBOX_URL"] + self.path, body, headers, method=self.command)
        with urlopen(req, timeout=15) as res:
            if self.path.endswith("/executions"):
                keys.append(headers["Idempotency-Key"])
                if len(keys) == 1:
                    res.read()
                    return
            self.send_response(res.status)
            self.send_header("Content-Type", res.headers.get("Content-Type", "application/json"))
            self.end_headers()
            if self.path.endswith("/events"):
                cursors.append(headers["Last-Event-ID"])
                if len(cursors) == 1:
                    for line in res:
                        self.wfile.write(line)
                        if line.startswith(b"data:"):
                            self.wfile.write(b"\n")
                            return
            self.wfile.write(res.read())

    do_GET = do_POST = forward


with ThreadingHTTPServer(("127.0.0.1", 0), Disconnect) as proxy:
    url = f"http://127.0.0.1:{proxy.server_port}"
    thread = threading.Thread(target=proxy.serve_forever, daemon=True)
    thread.start()
    try:
        for language in ("python", "typescript"):
            keys, cursors = [], []
            with Sandbox.create() as box:
                if language == "python":
                    result = Sandbox.connect(box.id, base_url=url).run(
                        ["sh", "-c", "echo once >> marker; echo first; sleep 0.2; echo second"])
                    assert result.stdout == "first\nsecond\n" and result.exit_code == 0, result
                else:
                    subprocess.run(["pnpm", "--dir", "sdk/typescript", "exec", "node", "--input-type=module",
                                    "-e", """
import { Sandbox } from './dist/index.js'
import assert from 'node:assert/strict'
const box = await Sandbox.connect(process.env.TEST_ID)
const result = await box.run(['sh', '-c', 'echo once >> marker; echo first; sleep 0.2; echo second'])
assert.equal(result.stdout, 'first\\nsecond\\n')
assert.equal(result.exitCode, 0)
"""], check=True, env=dict(os.environ, KITEBOX_URL=url, TEST_ID=box.id))
                assert len(keys) == 2 and keys[0] == keys[1], keys
                assert cursors == ["0", "1"], cursors
                assert box.read_file("marker") == b"once\n"
            print(f"Verified {language} lost Start response and automatic stream recovery")
    finally:
        proxy.shutdown()
        thread.join()
