# KiteBox

**English** · [简体中文](README.zh-CN.md)

KiteBox is a lightweight sandbox framework for AI agents. Each sandbox provides a Linux environment with a time-limited lease. Your application can start and cancel processes, resume reading output after a disconnect, transfer files, and keep a workspace for later tasks. You choose the model and tools and control the workflow.

[Local quickstart](#local-quickstart) · [Hosted mode](#hosted-mode) · [OpenAPI specification](docs/openapi.yaml) · [Architecture and trade-offs](docs/architecture.md) · [Kubernetes deployment](docs/kubernetes.md)

The architecture and deployment guides are in Chinese.

| Deployment | Requirements | Best suited for |
|---|---|---|
| Single host (default) | Local Docker CLI and Docker Engine, built-in SQLite in WAL mode | Development and trusted automation |
| Cluster (optional) | Kubernetes, PostgreSQL, a network plugin that enforces NetworkPolicy | Scheduling across nodes or running multiple controller replicas |

The `kiteboxd` controller manages authentication, leases, quotas, and cleanup. Each sandbox runs its own `kitebox-runner`. Docker sandboxes start offline. The controller uses the CLI for lifecycle operations and reuses a private Docker Engine exec stream over a local Unix socket, saving one resident CLI process per sandbox. Remote contexts, explicit `DOCKER_API_VERSION` settings and unsupported engines use the CLI transport. On Kubernetes, the controller connects directly to the Pod over mutual TLS. Both deployments use the same HTTP API and execution protocol.

## Local quickstart

On macOS or Linux, start Docker Engine with Linux containers and have curl, jq, and OpenSSL available. Run the [installer](install.sh) to start the controller.

```sh
curl -fsSL https://raw.githubusercontent.com/zonemeen/kitebox/main/install.sh | sh
export KITEBOX_TOKEN="$(cat "$HOME/.kitebox/token")"
```

A fresh install verifies the latest stable GitHub release against its SHA-256 manifest, installs it in `~/.kitebox`, prepares the Python image, and waits for `http://127.0.0.1:8090` to become ready. Stop the controller with the printed `kill` command. Running the script again reuses your binaries, configuration and token. Use the default Docker setup for trusted code.

For **v1.1.1 from this checkout**, run `make release`, then `KITEBOX_RELEASE_DIR="$PWD/dist/v1.1.1" ./install.sh` and install the matching SDK from that directory. The pinned SDK downloads below cover the published v0.1.0 basics. See the [upgrade and recovery guide in Chinese](docs/operations.md).

<details>
<summary>Manual installation or source build</summary>

Download `kitebox-OS-ARCH.tar.gz` from [GitHub Releases](https://github.com/zonemeen/kitebox/releases/latest), extract it, and enter the extracted directory. Choose `darwin` for macOS or `linux` for Linux, and `arm64` for Apple silicon or 64-bit ARM, or `amd64` for Intel or AMD.

Each archive includes the controller, Linux Runner, and default configuration. No Go installation is needed. To build from source, run `make build` in the repository root first (Go 1.26+ and Make).

```sh
image=$(jq -r '.tenants[0].profiles.python.image' kitebox.json)
docker image inspect "$image" >/dev/null 2>&1 || docker pull "$image"
export KITEBOX_TOKEN="$(openssl rand -hex 32)"
./bin/kiteboxd -config kitebox.json &
controller=$!
curl -fsS --retry 5 --retry-connrefused --retry-delay 1 http://127.0.0.1:8090/readyz
```

Stop a manually started controller with `kill "$controller"`.

</details>

### Python and TypeScript SDKs

Choose either SDK in the same terminal. Both read `KITEBOX_TOKEN` and connect to `http://127.0.0.1:8090` by default. To use a remote controller, set `KITEBOX_URL` to its origin, such as `https://sandbox.example.com`, without `/v1`. Keep the token on the application server.

**Python 3.10+**

```sh
python3 -m pip install https://github.com/zonemeen/kitebox/releases/download/v0.1.0/kitebox-0.1.0-py3-none-any.whl
```

```python
from kitebox import Sandbox

with Sandbox.create() as box:
    result = box.run_code("print(6 * 7)")
    print(result.stdout)  # 42
```

**TypeScript · Node.js 20+**

```sh
pnpm add https://github.com/zonemeen/kitebox/releases/download/v0.1.0/kitebox-sdk-0.1.0.tgz
```

```ts
import { Sandbox } from '@kitebox/sdk'

const box = await Sandbox.create()
try {
  const result = await box.runCode('print(6 * 7)')
  console.log(result.stdout) // 42
} finally {
  await box.close()
}
```

`create` waits for a ready sandbox with the `python` profile and a 300-second lease by default. Use `run(argv)` for other commands. The default execution timeout is 30 seconds. Results include `state`, `stdout`, `stderr`, and `exit_code` (Python) or `exitCode` (TypeScript). Transfer bytes with `write_file` / `read_file` or `writeFile` / `readFile`. Both examples clean up the sandbox.

### Multi-turn sessions (source build)

Build the controller, Runner and SDKs from the same checkout for the following features. See the [session guide in Chinese](docs/agent-sessions.md) and the [HTTP contract](docs/openapi.yaml).

```ts
import { Sandbox } from './sdk/typescript/dist/index.js'

const box = await Sandbox.create()
try {
  const job = await box.start(['cat'], { interactive: true })
  await job.write('hello\n', true)
  const result = await job.wait()
  console.log(result.stdout, result.exitCode, result.outputTruncated)
} finally {
  await box.close()
}
```

- Supply `idempotency_key` (Python) or `idempotencyKey` (TypeScript) to create and start. Keep the sandbox ID, execution ID and last processed event sequence. Reconnect with `Sandbox.connect(id)`, then call `box.execution(runId).events(after)`. Both clients retry a lost submission once with the same key and resume interrupted streams twice. Use `status()`, `cancel()` and `wait()` on the handle. The default collection limit is 1 MiB across both output streams. A gap or a local limit sets the truncation flag and preserves the terminal result when available.
- If neither submission response can be confirmed, recover the original key from `SubmissionError.idempotency_key` or `SubmissionError.idempotencyKey`. Retry with the same arguments. Use `Sandbox.list()` to find sandboxes and `Sandbox.metrics()` to read Prometheus text. `box.port_url(port)` or `box.portUrl(port)` gives a service URL. Supply authorization separately.
- Commands accept a workspace-relative `cwd`, per-command `env` (including executable lookup via `PATH`), initial `stdin` and optional `interactive` or `pty` mode. Each input chunk accepts up to 32 KiB, within a 64 KiB JSON request. Call `write` to send input and `resize(rows, cols)` for PTYs. Acknowledgement means queued. Avoid replaying input after connection loss.
- Use `info()`, `budget()`, `renew(seconds)`, `pause()` and `resume()` on the sandbox. Pausing stops managed command groups while leases, timeouts and resource reservations continue. Existing connections and detached processes can remain active. Profiles with managed services cannot pause.
- Use `workspace` on creation for durable storage. After closing the sandbox, call `release_workspace()` or `releaseWorkspace()` to delete the volume. Directory upload and download use `upload_dir` and `download_dir` or `uploadDir` and `downloadDir`. Download into a new directory. `snapshot()`, `restore(files)` and `clone()` copy ordinary files via SDK memory, up to 64 MiB and 1,000 entries. Quiesce writers first. Empty directories, modes and process state are excluded. Special files and symlinks are rejected.
- Use `SandboxPool` for an optional reserve of 1–16 fresh, leased boxes of a single profile. Call `fill()` to populate or replenish, `take()` to claim once, and `close()` to discard the unused reserve. The caller closes every claimed box. In TypeScript, await these calls. The default deployment starts no pool.

### Run the examples

After installing your SDK, run the [examples](examples/) from the repository root. `run_code` prints `55` by default or accepts your agent’s Python source as its first argument. `file_processing` uploads a CSV of orders, computes the total in the sandbox, and downloads `{"total": 22}`.

```sh
# Python
python3 examples/python/run_code.py
python3 examples/python/file_processing.py

# TypeScript
pnpm dlx tsx examples/typescript/run_code.ts
pnpm dlx tsx examples/typescript/file_processing.ts
```

### curl example

The controller listens on `127.0.0.1:8090` by default. In the same terminal, create a sandbox with a five-minute lease, upload a file, and use Python to convert its contents to uppercase. The last commands delete the sandbox and wait for cleanup. Use a fresh idempotency key for each new operation and reuse the original key when retrying it.

```sh
base=http://127.0.0.1:8090/v1
kb_request() { curl -fsS -H "Authorization: Bearer $KITEBOX_TOKEN" "$@"; }
key=$(openssl rand -hex 12)
id=$(kb_request -H "Idempotency-Key: $key" -H 'Content-Type: application/json' \
  -d '{"profile":"python","ttl_seconds":300}' "$base/sandboxes" | jq -er .id)
box="$base/sandboxes/$id"
kb_wait() {
  for i in $(seq 1 130); do
    state=$(kb_request "$box" | jq -er .state) || return 1
    [ "$state" = "$1" ] && return 0
    [ "$state" = Terminated ] && return 1
    sleep 1
  done
  return 1
}
kb_wait Ready
kb_request -X PUT --data-binary 'hello kitebox' "$box/files?path=input.txt"
run=$(kb_request -H "Idempotency-Key: $key-run" -H 'Content-Type: application/json' \
  -d '{"argv":["python","-c","print(open(\"input.txt\").read().upper())"],"timeout_seconds":10}' \
  "$box/executions" | jq -er .id)
kb_request -N "$box/executions/$run/events"
kb_request "$box/executions/$run"
kb_request -X DELETE "$box"
kb_wait Terminated
```

The `data` field in the stdout event is Base64-encoded. It decodes to `HELLO KITEBOX` followed by a newline. A successful run returns `state` set to `exited` and `exit_code` set to 0.

Stopping the controller leaves the sandboxes and state database intact. The controller resumes managing existing leases when it restarts. New Runners also enforce their last confirmed deadline while the controller is offline.

## API behavior and limits

- Creating a sandbox or starting an execution returns HTTP 202. Wait for `Ready` before using the sandbox and for `Terminated` after requesting deletion. Timestamps are Unix seconds. Renew with the current `version` and an `expires_at` up to 24 hours from creation. A stale version or a lease that expires while waiting for the database lock returns 409.
- Retry a create or execution request for the same tenant and target with the original `Idempotency-Key` and parameters. KiteBox returns the stored record throughout its retention window, including after termination. Changing the parameters returns 409. New executions require a `Ready` sandbox with a valid lease. During `service_unhealthy`, you can still query, cancel or stream existing executions while the lease is valid and the Runner is reachable.
- Pass the command as an `argv` array. Processes start in `/work` by default. To use shell syntax, explicitly invoke a shell available in the image. If cancellation reaches the Runner before the start request, it records the execution ID and prevents the command from running. Cancellation and timeouts terminate the running process group. Check the final execution state for the outcome.
- Resume a server-sent events (SSE) stream with `Last-Event-ID`. Quiet streams send keepalive comments without advancing the cursor. Each active execution and the last 16 completed executions retain the most recent 256 KiB or 256 events, whichever limit is reached first. A `gap` event signals missing output.
- Retrieve any required output before the Runner exits. Output lives in memory. The controller checks pending results during the last two seconds of the lease and before cleanup. If it cannot confirm a result, it records `unknown` and never replays the command automatically.
- File paths are relative to the workspace and resolved with Go’s `os.Root`. Uploads use a temporary file in the destination directory and replace the target atomically. The upload limit is 64 MiB. A directory listing supports up to 1,000 entries. You can delete files and empty directories.
- Each sandbox can run up to 8 process groups concurrently. The default lifetime limit is 128 execution IDs. Set `execution_limit` in the profile to a value from 1 to 4096 to change it. A `rejected` execution includes a `reason` identifying which limit was reached. Each SSE stream is limited to 4 MiB/s. Control requests, file transfers, and event streams have separate concurrency limits.
- `/healthz` checks the HTTP process. `/readyz` checks the state database. Check the individual sandbox state before running a command. The authenticated `/metrics` endpoint exposes Prometheus request counters.

## Configuration and trust boundaries

Copy [kitebox.json](kitebox.json) and pass its path with `-config`. Each tenant has its own identity, concurrent sandbox `limit`, and allowed `profiles`. Administrators pin image digests, CPU in millicores, memory, and disk budgets. They can also specify a `runtime_class`. Callers cannot supply arbitrary images, host paths, or privileged options.

| Setting | Purpose |
|---|---|
| `token_env` | Names the environment variable containing a unique random token of at least 32 bytes. Clients use Bearer authentication. |
| `identity` | Alternative to `token_env`. Matches the single URI SAN in a client certificate verified against `client_ca`. |
| `listen`, `cert`, `key` | Listen address and paths to the PEM certificate and key. Non-loopback listeners require server TLS. |
| `runner`, `docker_context` | Absolute path to the local Runner or a path relative to the startup directory. The Docker daemon must be able to mount it read-only. The current Docker context is the default. |
| `KITEBOX_DB` | Single-host controllers use `.kitebox/state.db` by default, or `.kitebox/hosted.db` in hosted mode. Use one controller per local database. Cluster replicas share a PostgreSQL connection URL. |
| `history_retention_days` | Top-level setting. Zero (default) keeps all history. A value of 1–36500 deletes terminated boxes, executions, idempotency and audit records after that many days. A purged key can start a new operation. |
| `workspace_limit` | Maximum retained workspaces per tenant. Defaults to 0. When enabled, pass a `workspace` name at creation. Names are scoped to each tenant, and only one sandbox can mount a workspace at a time. |
| `workspace_retention_days` | Top-level setting. Zero (default) retains idle storage indefinitely. A value of 1–36500 starts a deletion timer at confirmed detachment. Reattaching resets the timer. Back up idle data before enabling or shortening this setting. |

### Hosted mode

Use the [hosted configuration](deploy/hosted.json) on a dedicated Linux Docker host. [Install gVisor](https://gvisor.dev/docs/user_guide/install/), register `runsc` in Docker, and enable CPU, memory and PID limits on cgroup v2. Build from the current source tree. The v0.1.0 binaries predate hosted mode. The test requires Python 3.10+.

```sh
docker pull "$(jq -r '.tenants[0].profiles.python.image' deploy/hosted.json)"
make test-hosted
export KITEBOX_TOKEN="$(openssl rand -hex 32)"
./bin/kiteboxd -config deploy/hosted.json
```

- With `hosted: true`, a disposable container probes each image before the controller listens. During preflight and real startup, the Runner requires a kernel release ending in `-gvisor` and only a loopback interface. The controller checks Docker runtime, network and resource settings when connecting. Missing runsc prevents startup. This mode rejects Kubernetes configurations.
- Only `network: "none"` is allowed. Port forwarding, extra mounts, custom seccomp profiles and persistent workspaces are disabled. Keep the hosted database separate from development data.
- Give each tenant a distinct identity, an instance `limit` and a `quota`. Active reservations use the original profile’s `cpu_millis`, `memory_mib` and `storage_mib` (work directory, `/tmp` and additional memory mounts). The sample reserves 1 CPU, 256 MiB of memory and 96 MiB of storage per sandbox, enough for two concurrent sandboxes. Excess requests return HTTP 429. Reservations are released at `Terminated`. Other deployments can opt into the same quotas.
- The sample listens on loopback. Before public use, rerun the test on the target host and verify runtime provenance, total node capacity, TLS, authentication and ingress rate limiting. The kernel marker helps catch configuration mistakes. It cannot establish trust in the host.

### Optional profile settings

Merge only the fields you need into a tenant's profile in [kitebox.json](kitebox.json). The controller records the profile when it creates a sandbox. Updates apply to new sandboxes.

```json
{
  "network": "web",
  "ports": [4500],
  "work_dir": "/project",
  "uid": 1000,
  "gid": 1000,
  "tmp_mib": 64,
  "env": {"TMPDIR": "/scratch"},
  "mounts": [
    {"path": "/scratch", "size_mib": 16},
    {"path": "/tools", "volume": "agent-tools"}
  ],
  "seccomp_profile": "deploy/bwrap.json"
}
```

- **Network.** The default is `none`. Docker joins an existing network named `web`. A shared bridge can allow outbound traffic and access between its members. Use a dedicated network and enforce destination rules at the firewall or proxy. Kubernetes sets `kitebox.io/network=web`. Apply the [optional egress policy](deploy/egress.yaml) alongside [isolation.yaml](deploy/isolation.yaml) to allow cluster DNS and outbound IPv4 TCP 443 with the listed exclusions.
- **Services.** No ports are enabled by default. Bind the service to `127.0.0.1` inside the sandbox. Once it is listening, send authenticated HTTP requests or a WebSocket handshake to `/v1/sandboxes/{box}/ports/4500/`. The Runner forwards the remaining path and query over its private channel. No host port or Kubernetes Service is needed. A connection ends by the original lease deadline. Reconnect after renewal to use the extended lease. The sandbox response lists approved `ports` (1024–65535, excluding 8443). The proxy strips controller authorization and cookies. Use `X-KiteBox-Service-Authorization` for a separate upstream authorization header.
- **Execution.** The working directory, default home and file API root share `work_dir` (default `/work`). The UID defaults to 65532 and the GID to the UID. Keep them consistent when reattaching a workspace. `tmp_mib` sizes `/tmp` (default 32 MiB). For each additional mount, specify a private memory filesystem size or an existing read-only Docker volume or PVC. Mount paths must be absolute and disjoint. Use `env` for non-secret settings only. Values appear in the profile snapshot and Runner arguments.
- **Nested isolation.** Omit `seccomp_profile` to keep the runtime default. The optional [bubblewrap profile](deploy/bwrap.json) requires unprivileged user namespaces and compatible host security policies. Docker resolves the path from the controller's working directory. On Kubernetes, provision that relative path under each eligible node's kubelet seccomp directory. The profile permits additional system calls. Review it for your runtime before enabling it.

For optional restricted HTTPS access on trusted local Docker hosts, run [deploy/proxy.sh](deploy/proxy.sh) and apply its printed `network` and `https_proxy` values to the profile. This requires an isolated, internal IPv4 bridge. The separate proxy allows CONNECT to port 443 for [listed package hosts](deploy/squid.conf). It does not inspect encrypted content. Use a separate network per trust domain because peers can communicate on the bridge. Private and synthetic DNS answers may be denied. Hosted mode stays offline. Kubernetes uses NetworkPolicy.

### Managed services and readiness

Merge these fields into the sample `python` profile to start a preview server with the sandbox. `services` defines processes and probes. Only `ports` grants proxy access. Leave an internal service out of `ports` to keep it private.

```json
{
  "ports": [4500],
  "services": [{
    "name": "preview",
    "argv": ["python", "-m", "http.server", "4500", "--bind", "127.0.0.1"],
    "port": 4500,
    "http_path": "/",
    "startup_seconds": 15,
    "restart_limit": 2
  }]
}
```

- The Runner starts foreground commands in the workspace and stops their process groups at shutdown. Each service needs a unique name and probe port within the profile. Controller restarts leave running services intact. Ordinary executions are never automatically replayed.
- A sandbox becomes `Ready` after every service passes its probe. Probes connect to `127.0.0.1` over TCP. Set `http_path` to require a 2xx response to an HTTP GET without following redirects. The startup deadline defaults to 30 seconds and allows up to 120 seconds.
- After startup, probes run one second apart with a one-second timeout. The first failure gates service access. The controller marks the sandbox `Unavailable` on its next sample. Three consecutive failures, a process exit or a startup timeout trigger the restart policy. `restart_limit` allows 0–10 restarts per service over the sandbox lifetime and defaults to 0. Retries wait one second initially and double the delay up to 16 seconds. Exhausting the budget terminates the sandbox with `service_failed`.
- `GET /v1/sandboxes/{box}` returns the latest `health` sample. `checked_at` records its time. `startup_ms` estimates the time to first readiness from the second-precision creation timestamp. `services` reports state, failure reason, restart count and startup latency for the current attempt. Sandbox CPU time and memory come from cgroup v2. Service CPU time and RSS cover the main process only. Missing readings are omitted. The authenticated `/metrics` endpoint exports these samples for the caller's tenant without contacting each Runner.

### Controller outages and renewals

New Runners exit at the last confirmed deadline. Docker removes the container. After recovery, the controller cleans up Kubernetes Pod objects and releases quotas and workspace locks. This relies on a working Runner and host clock. Use runtime-enforced deadlines if you require independent termination guarantees.

The controller commits a renewal before sending a signed deadline to the Runner. A 503 can mean the write succeeded without acknowledgement. Fetch the current `version` and `expires_at`, then retry the same target with that version. A Runner that missed the update still exits at its previous deadline. Sandboxes created before the upgrade retain the previous lease behavior.

### Retained workspaces

Workspaces are temporary by default. Retained workspaces use Docker named volumes or Kubernetes persistent volume claims (PVCs). The `workspace_id` returned when you create or query a sandbox stays the same across reattachments. Recreating a workspace with the same name assigns a new ID. If previously used storage is missing, the sandbox terminates with `workspace_missing` and the workspace record remains available for recovery. Standard Docker named volumes lack a hard per-directory quota. Use them for trusted workloads or with separate storage quotas.

Even after sandbox history expires, use `GET /v1/workspaces`, `Sandbox.list_workspaces()` or `Sandbox.listWorkspaces()` to find workspace IDs, states and optional expiration times. To release an idle volume, use `Sandbox.delete_workspace(name, workspace_id)` or `Sandbox.deleteWorkspace(name, workspaceId)`.

For `DELETE /v1/workspaces/{name}`, send `If-Match: "<workspace_id>"`, including the double quotes. The controller periodically retries authorized deletions. On `409 pending`, retry with the original ID. A 204 response confirms release. A missing header returns 428. A 412 response means the name now identifies a new workspace. Stop retrying in that case.

### Upgrades and operations

Stop writes and old controllers, then back up the database and retained storage before upgrading both the controller and Runner. On first startup, KiteBox migrates the database and marks unresolved executions in terminated sandboxes as `unknown`. Use an explicit `KITEBOX_VERSION` release tag or `KITEBOX_RELEASE_DIR` to replace installed binaries. The installer backs up an existing SQLite database with `sqlite3`. Keep that backup with the previous binaries and configuration until acceptance is complete.

**Standard containers share the host kernel.** The default single-host setup is intended for trusted workloads. Before running mutually untrusted code, configure and verify an isolation runtime such as gVisor or Kata, network policies, and node resource limits. Keep Docker sockets, controller tokens, and cluster management credentials out of sandboxes. Each sandbox is a single trust domain. Processes inside it can affect each other.

The database stores sandbox records, execution states, idempotency digests, and key lifecycle audit events. Profile snapshots include service arguments. Keep secrets out of them. Ad hoc execution arguments and file contents stay out of the database. For long-running deployments, back up, export, and archive records according to your organization’s retention policy.

## Development and testing

| Command | What it does |
|---|---|
| `make build` | Builds the controller for the host and the Runner for Linux. Set `RUNNER_ARCH=amd64` or `RUNNER_ARCH=arm64` to cross-compile the Runner. |
| `make release` | Builds four single-host archives, both SDK packages, and SHA-256 checksums in `dist/v1.1.1/`. Also requires uv, Node.js 22.13+, and pnpm 11.9.0. |
| `make test-release` | Installs packaged clients in a temporary home, rejects a damaged archive and checks upgrade backups. Requires sqlite3. |
| `make test-compat` | Checks the v0.1.0 contract, SQLite upgrade and rollback, a live old Runner and both older SDKs. Requires the v0.1.0 tag. |
| `make test-postgres` | Checks concurrent admission, renewals, retention and backup restoration in disposable PostgreSQL. |
| `make test-faults` | Stops a private controller and container abruptly, then checks recovery and execution outcomes. |
| `make test-sdk` | Builds both clients and tests recovery, interactive processes, file operations and pooling against an isolated local controller. |
| `make test-egress` | Verifies the allowlist proxy and bridge restrictions using a local test destination. |
| `make eval` | Runs deterministic Agent workflows with a private controller and Docker. Saves `dist/eval.json` and compares six metrics with the first successful run on matching hardware and load. See [evaluation details](docs/agent-sessions.md#agent-工作流评测). |
| `make eval-soak` | Repeats the workload on one controller for six hours. Checks simultaneous streams, cleanup, RSS and open file descriptors. Use `KB_ROUNDS=12 make eval-soak` for a short run. See `dist/eval-soak.json` for progress and results. |
| `make eval-agent` | Optional [real-model evaluation](docs/agent-sessions.md#真实模型评测) using Codex CLI signed in with ChatGPT. Runs six projects three times with `gpt-6.2-sol` at `high` effort. Consumes Codex quota. Runs manually, outside CI. See `dist/eval-agent.json`. |
| `make bench` | Measures creation, first output, cancellation, renewal, transfers, cleanup and memory. Tune `KB_CONCURRENCY`, `KB_ROUNDS`, `KB_COMMANDS`, `KB_STREAMS` per sandbox and `KB_UPLOAD_MIB`. |
| `./tests/sdk.sh` | Tests commands, files, timeouts, and cleanup with both SDKs installed and a running controller. |
| `make cluster` | Builds the Linux controller with the Kubernetes adapter and the Linux Runner. |
| `make test` | Runs static checks, Go tests with race detection and the evaluation logic's unit tests. Requires Python 3.10+ with the standard library. |
| `make test-docker` | Uses the locally cached example image to test command execution, file transfers, controller restarts, cancellation, retained workspaces, application recovery and offline expiry in real containers. |
| `make test-hosted` | Checks loopback-only networking, resource limits, tenant isolation, quota rejection and release using real runsc. |
| `make test-cluster` | Uses Docker Desktop’s `docker-desktop` cluster. Creates a temporary namespace and PostgreSQL instance, verifies two controller replicas, service recovery and mutual TLS, then cleans up. |
| `make test-isolation` | Checks TCP ingress and egress in two temporary namespaces. Set `KITEBOX_TEST_CONTEXT` to a dedicated test cluster. |

The core logic lives in [kitebox.go](kitebox.go), [store.go](store.go), [execution.go](execution.go), and [http.go](http.go). Runtime adapters and the Runner live under `internal/`. The executable entry points are in `cmd/`. The repository includes the [Runner protocol definition](internal/wire/runner.proto) and generated Go files.

## License

KiteBox is licensed under the [Apache License 2.0](LICENSE).

[Back to top](#kitebox)
