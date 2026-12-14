"""Synchronous client for the KiteBox HTTP API."""

import base64
import json
import os
import time
import uuid
from contextlib import suppress
from dataclasses import dataclass
from urllib.parse import urlencode
from urllib.request import Request, urlopen


@dataclass(frozen=True)
class Result:
    id: str
    state: str
    exit_code: int | None
    stdout: str
    stderr: str


class Sandbox:
    id: str

    def __init__(self, base_url: str, token: str):
        self._url = base_url.rstrip("/") + "/v1/sandboxes"
        self._token = token

    @classmethod
    def create(
        cls,
        profile: str = "python",
        *,
        ttl_seconds: int = 300,
        base_url: str | None = None,
        token: str | None = None,
    ) -> "Sandbox":
        box = cls(
            base_url or os.getenv("KITEBOX_URL", "http://127.0.0.1:8090"),
            token or os.environ["KITEBOX_TOKEN"],
        )
        spec = {"profile": profile, "ttl_seconds": ttl_seconds}
        with box._request("POST", data=spec) as response:
            box.id = json.load(response)["id"]
        box._url += "/" + box.id
        try:
            box._wait("Ready", 130)
        except BaseException:
            with suppress(Exception):
                box.close()
            raise
        return box

    def _request(self, method, path="", data=None):
        headers = {}
        if method == "POST":
            headers["Content-Type"] = "application/json"
            headers["Idempotency-Key"] = uuid.uuid4().hex
            data = json.dumps(data).encode()
        elif method == "PUT":
            headers["Content-Type"] = "application/octet-stream"
        request = Request(self._url + path, data, headers, method=method)
        request.add_unredirected_header("Authorization", "Bearer " + self._token)
        return urlopen(request, timeout=125 if path.startswith("/files") else 30)

    def _wait(self, target, seconds):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            with self._request("GET") as response:
                info = json.load(response)
            if info["state"] == target:
                return
            if info["state"] == "Terminated":
                raise RuntimeError("Sandbox terminated: " + info.get("reason", "unknown"))
            time.sleep(0.5)
        raise TimeoutError(f"Sandbox {self.id} did not reach {target}")

    def run(self, argv: list[str], timeout_seconds: int = 30) -> Result:
        command = {"argv": argv, "timeout_seconds": timeout_seconds}
        with self._request("POST", "/executions", command) as response:
            run = json.load(response)
        if run["state"] == "rejected":
            return Result(run["id"], "rejected", None, "", "")

        output = {"stdout": bytearray(), "stderr": bytearray()}
        with self._request("GET", f"/executions/{run['id']}/events") as events:
            # KiteBox sends one JSON data line per SSE event.
            for line in events:
                if not line.startswith(b"data:"):
                    continue
                event = json.loads(line[5:])
                stream = event["stream"]
                if stream == "gap":
                    raise RuntimeError("KiteBox dropped part of the output")
                if stream in output:
                    output[stream].extend(base64.b64decode(event["data"]))
                if stream == "result":
                    result = event["result"]
                    return Result(
                        run["id"], result["state"], result.get("exit_code"),
                        output["stdout"].decode(errors="replace"),
                        output["stderr"].decode(errors="replace"),
                    )
        raise RuntimeError("KiteBox stream ended before the result")

    def run_code(self, code: str, timeout_seconds: int = 30) -> Result:
        return self.run(["python", "-c", code], timeout_seconds)

    def write_file(self, path: str, data: bytes) -> None:
        with self._request("PUT", "/files?" + urlencode({"path": path}), data):
            pass

    def read_file(self, path: str) -> bytes:
        with self._request("GET", "/files?" + urlencode({"path": path})) as response:
            return response.read()

    def close(self) -> None:
        with self._request("DELETE"):
            pass
        self._wait("Terminated", 30)

    def __enter__(self) -> "Sandbox":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()
