"""Synchronous, standard-library client for the KiteBox HTTP API."""

from __future__ import annotations

import base64
import json
import os
import re
import time
import uuid
from contextlib import suppress
from dataclasses import dataclass
from http.client import HTTPException
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen


def _id(value):
    if not re.fullmatch("[0-9a-f]{32}", value):
        raise ValueError("Invalid KiteBox ID")
    return value


def _encode(data):
    return base64.b64encode(data.encode() if isinstance(data, str) else data).decode()


@dataclass(frozen=True)
class Result:
    id: str
    state: str
    exit_code: int | None
    stdout: str
    stderr: str
    output_truncated: bool = False
    reason: str | None = None


@dataclass(frozen=True)
class Event:
    seq: int
    stream: str
    data: bytes
    result: dict | None = None


class StreamError(RuntimeError):
    """Resume with box.execution(execution_id).events(after=last_event_id)."""

    def __init__(self, execution_id, after):
        self.execution_id = execution_id
        self.last_event_id = after
        super().__init__(f"Execution {execution_id} interrupted after event {after}")


class SubmissionError(RuntimeError):
    """The server may have accepted the operation. Retry with this key and the same arguments."""

    def __init__(self, key):
        self.idempotency_key = key
        super().__init__("Submission unconfirmed, retry with the same idempotency key")


class Execution:
    def __init__(self, box, execution_id, initial=None):
        self.id = _id(execution_id)
        self._box = box
        self._initial = initial
        self._path = "/executions/" + self.id

    def status(self) -> dict:
        return self._box._json("GET", self._path)

    def cancel(self) -> dict:
        return self._box._json("DELETE", self._path)

    def write(self, data: bytes | str = b"", *, eof=False):
        self._box._json("POST", self._path + "/input", {"data": _encode(data), "eof": eof})

    def resize(self, rows: int, cols: int):
        self._box._json("POST", self._path + "/input", {"rows": rows, "cols": cols})

    def events(self, after: int = 0, *, retries: int = 2):
        """Yield decoded bytes and explicit gap/result events. Never resubmit a command."""
        if after < 0 or retries < 0:
            raise ValueError("Negative cursor or retry count")
        for attempt in range(retries + 1):
            try:
                with self._box._request("GET", self._path + "/events",
                                        headers={"Last-Event-ID": str(after)}) as response:
                    if response.status == 204:
                        return
                    for line in response:
                        if not line.startswith(b"data:"):
                            continue
                        item = json.loads(line[5:])
                        after = item["seq"]
                        yield Event(after, item["stream"], base64.b64decode(item.get("data", "")),
                                    item.get("result"))
                        if item["stream"] == "result":
                            return
            except HTTPError as exc:
                if exc.code not in (404, 409, 429, 502, 503, 504):
                    raise
                exc.close()
            except (OSError, HTTPException, json.JSONDecodeError):
                pass
            if attempt < retries:
                time.sleep(0.1 * (attempt + 1))
        raise StreamError(self.id, after)

    def wait(self, max_output_bytes: int = 1 << 20) -> Result:
        """Collect a bounded prefix of available bytes, preserving the real exit state."""
        if max_output_bytes < 0:
            raise ValueError("Negative output limit")
        streams = {"stdout": bytearray(), "stderr": bytearray()}
        result = self._initial or self.status()
        truncated = result["state"] == "unknown"
        if result["state"] not in ("rejected", "unknown"):
            try:
                for event in self.events():
                    if event.stream == "gap":
                        truncated = True
                    elif event.stream in streams:
                        chunk = event.data[:max_output_bytes]
                        streams[event.stream].extend(chunk)
                        max_output_bytes -= len(chunk)
                        truncated |= len(chunk) < len(event.data)
                    elif event.result:
                        result = event.result
                        break
            except StreamError as error:
                try:
                    result = self.status()
                except (OSError, HTTPException, json.JSONDecodeError):
                    raise error from None
                if result["state"] in ("running", "dispatching"):
                    raise
                truncated = True
        if result["state"] in ("running", "dispatching"):
            raise StreamError(self.id, 0)
        return Result(self.id, result["state"], result.get("exit_code"),
                      streams["stdout"].decode(errors="replace"),
                      streams["stderr"].decode(errors="replace"), truncated, result.get("reason"))


class Sandbox:
    id: str

    def __init__(self, base_url: str | None = None, token: str | None = None):
        self._base = (base_url or os.getenv("KITEBOX_URL", "http://127.0.0.1:8090")).rstrip("/")
        self._url = self._base + "/v1/sandboxes"
        self._token = token or os.environ["KITEBOX_TOKEN"]

    @classmethod
    def list(cls, *, limit=50, offset=0, base_url=None, token=None) -> list[dict]:
        """List this tenant's sandboxes, including retained terminal records."""
        return cls(base_url, token)._json("GET", "?" + urlencode({"limit": limit, "offset": offset}))

    @classmethod
    def metrics(cls, *, base_url=None, token=None) -> str:
        """Return the controller's Prometheus text for this tenant."""
        with cls(base_url, token)._request("GET", "/metrics", absolute=True) as response:
            return response.read().decode()

    @classmethod
    def list_workspaces(cls, *, limit=50, offset=0, base_url=None, token=None) -> list[dict]:
        query = urlencode({"limit": limit, "offset": offset})
        return cls(base_url, token)._json("GET", "/v1/workspaces?" + query, absolute=True)

    @classmethod
    def delete_workspace(cls, name, workspace_id, *, base_url=None, token=None, timeout=30):
        """Delete the specific detached volume, even if its sandbox history has expired."""
        cls(base_url, token)._release(name, workspace_id, timeout)

    @classmethod
    def create(cls, profile: str = "python", *, ttl_seconds: int = 300,
               workspace: str | None = None, idempotency_key: str | None = None,
               base_url: str | None = None, token: str | None = None) -> "Sandbox":
        box = cls(base_url, token)
        spec = {"profile": profile, "ttl_seconds": ttl_seconds}
        if workspace is not None:
            spec["workspace"] = workspace
        info = box._post_once("", spec, idempotency_key)
        box.id = _id(info["id"])
        box._url += "/" + box.id
        if info["state"] in ("Ready", "Paused"):
            return box
        try:
            box._wait("Ready", 130)
        except BaseException:
            # A caller-supplied key can refer to a previously created live box.
            if idempotency_key is None:
                with suppress(Exception):
                    box.close()
            raise
        return box

    @classmethod
    def connect(cls, sandbox_id: str, *, base_url=None, token=None) -> "Sandbox":
        box = cls(base_url, token)
        box.id = _id(sandbox_id)
        box._url += "/" + box.id
        box.info()
        return box

    def _request(self, method, path="", data=None, *, headers=None, absolute=False):
        headers = dict(headers or {})
        if method == "POST":
            headers["Content-Type"] = "application/json"
            data = json.dumps(data, ensure_ascii=False).encode()
        elif method == "PUT":
            headers["Content-Type"] = "application/octet-stream"
        url = self._base if absolute else self._url
        request = Request(url + path, data, headers, method=method)
        request.add_unredirected_header("Authorization", "Bearer " + self._token)
        return urlopen(request, timeout=125 if path.startswith("/files") else 30)

    def _json(self, method, path="", data=None, **kwargs):
        with self._request(method, path, data, **kwargs) as response:
            raw = response.read()
            return json.loads(raw) if raw else None

    def _post_once(self, path, data, key):
        key = key if key is not None else uuid.uuid4().hex
        for attempt in range(2):
            try:
                result = self._json("POST", path, data, headers={"Idempotency-Key": key})
                if not isinstance(result, dict) or not result.get("id") or not result.get("state"):
                    raise HTTPException("Incomplete submission response")
                return result
            except HTTPError as exc:
                if exc.code not in (502, 503, 504):
                    raise
                exc.close()
                if attempt:
                    raise SubmissionError(key) from exc
            except (OSError, HTTPException, json.JSONDecodeError, UnicodeDecodeError) as exc:
                if attempt:
                    raise SubmissionError(key) from exc

    def _wait(self, target, seconds):
        deadline = time.monotonic() + seconds
        delay = 0.05
        while time.monotonic() < deadline:
            info = self.info()
            if info["state"] == target:
                return
            if info["state"] == "Terminated":
                raise RuntimeError("Sandbox terminated: " + info.get("reason", "unknown"))
            time.sleep(delay)
            delay = min(delay * 2, 0.5)
        raise TimeoutError(f"Sandbox {self.id} did not reach {target}")

    def info(self) -> dict:
        return self._json("GET")

    def port_url(self, port: int) -> str:
        """Authenticated service URL. Send the controller token in the Authorization header."""
        if not isinstance(port, int) or not 1024 <= port <= 65535 or port == 8443:
            raise ValueError("Invalid service port")
        return f"{self._url}/ports/{port}/"

    def budget(self) -> dict:
        return self._json("GET", "/budget")

    def renew(self, ttl_seconds: int = 300) -> dict:
        if not isinstance(ttl_seconds, int) or ttl_seconds <= 0:
            raise ValueError("Positive TTL required")
        info = self.info()
        return self._json("POST", "/renew", {"version": info["version"],
                          "expires_at": max(info["expires_at"], int(time.time()) + ttl_seconds)})

    def pause(self) -> dict:
        return self._json("POST", "/pause", {"version": self.info()["version"]})

    def resume(self) -> dict:
        return self._json("POST", "/resume", {"version": self.info()["version"]})

    def execution(self, execution_id: str) -> Execution:
        return Execution(self, execution_id)

    def start(self, argv: list[str], timeout_seconds: int = 30, *, cwd: str | None = None,
              env: dict[str, str] | None = None, stdin: bytes | str = b"",
              interactive=False, pty=False, idempotency_key: str | None = None) -> Execution:
        command = {"argv": argv, "timeout_seconds": timeout_seconds}
        if cwd is not None:
            command["cwd"] = cwd
        if env:
            command["env"] = env
        if stdin:
            command["stdin"] = _encode(stdin)
        if interactive:
            command["interactive"] = True
        if pty:
            command["pty"] = True
        accepted = self._post_once("/executions", command, idempotency_key)
        return Execution(self, accepted["id"], accepted)

    def run(self, argv: list[str], timeout_seconds: int = 30, *,
            max_output_bytes: int = 1 << 20, **options) -> Result:
        if not isinstance(max_output_bytes, int) or max_output_bytes < 0:
            raise ValueError("Invalid output limit")
        return self.start(argv, timeout_seconds, **options).wait(max_output_bytes)

    def run_code(self, code: str, timeout_seconds: int = 30, **options) -> Result:
        return self.run(["python", "-c", code], timeout_seconds, **options)

    def write_file(self, path: str, data: bytes) -> None:
        self._json("PUT", "/files?" + urlencode({"path": path}), data)

    def read_file(self, path: str, *, limit: int | None = None) -> bytes:
        with self._request("GET", "/files?" + urlencode({"path": path})) as response:
            if limit is None:
                return response.read()
            data = response.read(limit + 1)
            if len(data) > limit:
                raise ValueError("File exceeds remaining snapshot capacity")
            return data

    def list_files(self, path=".") -> list:
        return self._json("GET", "/entries?" + urlencode({"path": path})).get("entries", [])

    def remove_file(self, path: str) -> None:
        self._json("DELETE", "/files?" + urlencode({"path": path}))

    def release_workspace(self, timeout=30) -> None:
        info = self.info()
        if not info.get("workspace_id"):
            raise ValueError("No retained workspace")
        self._release(info["workspace"], info["workspace_id"], timeout)

    def _release(self, name, workspace_id, timeout):
        if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._-]{0,62}", name):
            raise ValueError("Invalid workspace name")
        deadline = time.monotonic() + timeout
        while True:
            try:
                self._json("DELETE", "/v1/workspaces/" + name, absolute=True,
                           headers={"If-Match": '"' + _id(workspace_id) + '"'})
                return
            except HTTPError as exc:
                if exc.code != 409 or json.load(exc).get("error") != "pending":
                    raise
                if time.monotonic() >= deadline:
                    raise TimeoutError("Workspace deletion pending") from exc
                time.sleep(0.5)

    def close(self) -> None:
        self._json("DELETE")
        self._wait("Terminated", 30)

    def __enter__(self) -> "Sandbox":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    def snapshot(self, path=".") -> dict[str, bytes]:
        """Copy ordinary files, bounded to 64 MiB and 1000 directory entries."""
        files, stack, count, left = {}, [""], 0, 64 << 20
        while stack:
            prefix = stack.pop()
            for item in self.list_files(_remote(path, prefix)):
                count += 1
                name = item["name"]
                if count > 1000 or item.get("special") or "/" in name:
                    raise ValueError("Snapshot contains special files or too many entries")
                key = _remote(prefix, name)
                if item.get("directory"):
                    stack.append(key)
                else:
                    files[key] = self.read_file(_remote(path, key), limit=left)
                    left -= len(files[key])
        return files

    def restore(self, files: dict[str, bytes], path="."):
        if len(files) > 1000 or sum(map(len, files.values())) > 64 << 20:
            raise ValueError("Snapshot too large")
        for key, data in files.items():
            self.write_file(_remote(path, key), data)

    def upload_dir(self, local, path="."):
        root = Path(local)
        if root.is_symlink() or not root.is_dir():
            raise ValueError("Expected a local directory")
        for file in root.rglob("*"):
            if file.is_symlink() or not (file.is_dir() or file.is_file()):
                raise ValueError("Unsupported directory entry")
            if file.is_file():
                with file.open("rb") as source:
                    data = source.read((64 << 20) + 1)
                if len(data) > 64 << 20:
                    raise ValueError("File larger than 64 MiB")
                self.write_file(_remote(path, file.relative_to(root).as_posix()), data)

    def download_dir(self, local, path="."):
        files = self.snapshot(path)
        root = Path(local)
        root.mkdir(mode=0o700, parents=True, exist_ok=False)
        for key, data in files.items():
            file = root / key
            file.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            with file.open("xb") as out:
                out.write(data)

    def clone(self, *, ttl_seconds=300) -> "Sandbox":
        files = self.snapshot()
        other = Sandbox.create(self.info()["profile"], ttl_seconds=ttl_seconds,
                               base_url=self._base, token=self._token)
        try:
            other.restore(files)
            return other
        except BaseException:
            with suppress(Exception):
                other.close()
            raise


def _remote(parent, key):
    if not key:
        return parent or "."
    if any(part in ("", ".", "..") for part in key.split("/")) or "\\" in key or ":" in key:
        raise ValueError("Unsafe relative path")
    return key if parent in ("", ".") else parent + "/" + key


class SandboxPool:
    """A finite reserve of unused boxes. The caller owns every box it takes."""

    def __init__(self, size=1, *, profile="python", ttl_seconds=300, base_url=None, token=None):
        if not 1 <= size <= 16:
            raise ValueError("Pool size must be 1–16")
        self._size = size
        self._options = dict(profile=profile, ttl_seconds=ttl_seconds, base_url=base_url, token=token)
        self._idle = []

    def fill(self):
        while len(self._idle) < self._size:
            self._idle.append(Sandbox.create(**self._options))
        return self

    def take(self) -> Sandbox:
        while True:
            try:
                box = self._idle.pop()
            except IndexError:
                return Sandbox.create(**self._options)
            try:
                info = box.info()
            except BaseException:
                with suppress(Exception):
                    box.close()
                raise
            if info["state"] == "Ready" and info["expires_at"] > time.time() + 5:
                return box
            box.close()

    def close(self):
        error = None
        while self._idle:
            try:
                self._idle.pop().close()
            except Exception as exc:
                error = exc
        if error:
            raise error

    def __enter__(self):
        try:
            return self.fill()
        except BaseException:
            with suppress(Exception):
                self.close()
            raise

    def __exit__(self, *args):
        self.close()
