"""Drop committed responses, interrupt SSE, and prove retries do not repeat side effects."""
import os
import subprocess
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.request import Request, urlopen

from kitebox import Sandbox, SubmissionError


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
                self.server.keys.append(headers["Idempotency-Key"])
                # First task recovers automatically. Second task loses both replies.
                if len(self.server.keys) in (1, 3, 4):
                    res.read()
                    return
            self.send_response(res.status)
            self.send_header("Content-Type", res.headers.get("Content-Type", "application/json"))
            self.end_headers()
            if self.path.endswith("/sandboxes") and self.command == "POST":
                self.server.creates.append(headers["Idempotency-Key"])
                if len(self.server.creates) == 1:
                    self.wfile.write(res.read()[:5])
                    return
            if self.path.endswith("/events"):
                self.server.cursors.append(headers["Last-Event-ID"])
                if len(self.server.cursors) == 1:
                    for line in res:
                        self.wfile.write(line)
                        if line.startswith(b"data:"):
                            self.wfile.write(b"\n")
                            return
            self.wfile.write(res.read())

    do_GET = do_POST = do_DELETE = forward


def python_client(url):
    with Sandbox.create(base_url=url) as box:
        result = box.run(["sh", "-c", "echo once >> marker; echo first; sleep 0.2; echo second"])
        assert result.stdout == "first\nsecond\n" and result.exit_code == 0, result
        cmd = ["sh", "-c", "echo twice >> marker"]
        try:
            box.start(cmd)
        except SubmissionError as exc:
            job = box.start(cmd, idempotency_key=exc.idempotency_key)
        else:
            raise AssertionError("Expected an unconfirmed submission")
        assert job.wait().exit_code == 0
        assert box.read_file("marker") == b"once\ntwice\n"


def typescript_client(url):
    subprocess.run(["pnpm", "--dir", "sdk/typescript", "exec", "node", "--input-type=module",
                    "-e", r"""
import { Sandbox, SubmissionError } from './dist/index.js'
import assert from 'node:assert/strict'
const box = await Sandbox.create()
try {
  const result = await box.run(['sh', '-c', 'echo once >> marker; echo first; sleep 0.2; echo second'])
  assert.equal(result.stdout, 'first\nsecond\n')
  assert.equal(result.exitCode, 0)
  const cmd = ['sh', '-c', 'echo twice >> marker']
  let key
  await assert.rejects(box.start(cmd), e => {
    key = e.idempotencyKey
    return e instanceof SubmissionError && !!key
  })
  assert.equal((await box.run(cmd, { idempotencyKey: key })).exitCode, 0)
  assert.equal(Buffer.from(await box.readFile('marker')).toString(), 'once\ntwice\n')
} finally { await box.close() }
"""], check=True, env=dict(os.environ, KITEBOX_URL=url))


def exercise(*clients):
    with ThreadingHTTPServer(("127.0.0.1", 0), Disconnect) as proxy:
        url = f"http://127.0.0.1:{proxy.server_port}"
        thread = threading.Thread(target=proxy.serve_forever, daemon=True)
        thread.start()
        try:
            for client in clients:
                creates, keys, cursors = [], [], []
                proxy.creates, proxy.keys, proxy.cursors = creates, keys, cursors
                client(url)
                assert len(creates) == 2 and creates[0] == creates[1], creates
                assert len(keys) == 5 and keys[0] == keys[1] != keys[2] == keys[3] == keys[4], keys
                assert cursors == ["0", "1", "0"], cursors
                print(f"Verified {client.__name__} truncated create, lost starts, key recovery and SSE resume")
        finally:
            proxy.shutdown()
            thread.join()


if __name__ == "__main__":
    exercise(python_client, typescript_client)
