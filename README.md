# KiteBox

[简体中文](#简体中文) · [English](#english)

## 简体中文

KiteBox 是面向 AI Agent 的轻量级沙箱框架，为每个任务提供有租期的 Linux 执行环境。你的应用可以启动和取消进程、断线后续读输出、传输文件，也可以保留工作区供后续任务使用。模型、工具选择和业务编排由应用管理。

[本地启动](#本地启动) · [API 契约](docs/openapi.yaml) · [架构设计与取舍](docs/architecture.md) · [集群部署](docs/kubernetes.md)

| 部署方式 | 依赖 | 适用场景 |
|---|---|---|
| 默认单机 | 本地 Docker CLI、Docker Engine、内置 SQLite WAL | 可信自动化与开发 |
| 可选集群 | Kubernetes、PostgreSQL、具备策略执行能力的网络插件 | 需要跨节点调度或多副本控制服务的环境 |

控制服务 `kiteboxd` 负责认证、租约、配额与回收。每个环境运行独立的 `kitebox-runner`。Docker 路径通过复用的私有执行通道连接，沙箱没有外部网络。集群路径使用双向 TLS 直连 Pod。两种方式共用 HTTP 接口和执行协议。

### 本地启动

在 Linux 或 macOS 上启动本地 Docker Engine，使用 Linux 容器。准备好 curl、jq 和 OpenSSL，在项目根目录运行以下命令。编译需要 Go 1.26+ 和 Make。已有适配本机的 `bin/kiteboxd` 和 Linux 版 `bin/kitebox-runner` 时，可跳过 `make build`。

```sh
make build
image=$(jq -r '.tenants[0].profiles.python.image' kitebox.json)
docker image inspect "$image" >/dev/null 2>&1 || docker pull "$image"
export KITEBOX_TOKEN="$(openssl rand -hex 32)"
./bin/kiteboxd -config kitebox.json &
controller=$!
curl -fsS --retry 5 --retry-connrefused --retry-delay 1 http://127.0.0.1:8090/readyz
```

默认监听 `127.0.0.1:8090`。在同一终端创建一个租期为 5 分钟的沙箱，上传文件，用 Python 将内容转为大写，然后销毁沙箱并停止控制服务。每轮使用新的幂等键，重试同一次请求时沿用原键。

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
kill "$controller"
```

输出流中 stdout 的 `data` 为 Base64，解码结果是 `HELLO KITEBOX` 和换行。正常结束时 `state` 为 `exited`，`exit_code` 为 0。停止控制服务不会清空实例或状态库，重启后会接管原租约。单机服务停机期间没有独立的到期回收进程。

### 使用约定

- 创建和执行返回 HTTP 202。创建后等待 `Ready`，删除后等待 `Terminated`。时间戳为 Unix 秒。续租提交当前 `version` 和新的 `expires_at`，从创建算起最长 24 小时。
- 同一租户对同一目标重试创建或执行请求时，沿用原 `Idempotency-Key` 和参数可获取原记录，参数变化返回 409。重试执行请求要求沙箱仍处于 `Ready` 且租约有效。执行结果不明时，使用原执行 ID 查询。框架不会在新环境重放命令。
- `argv` 是参数数组，工作目录是 `/work`。需要 shell 语义时由调用方明确选择镜像中提供的 shell。取消先于启动到达时，Runner 会记住该执行 ID，迟到的命令不会运行。运行中取消或超时会终止命令进程组，实际结果以执行终态为准。
- SSE 使用 `Last-Event-ID` 续读。每次执行最多保留最近 256 KiB 或 256 个事件，淘汰会报告 `gap`。文本和二进制输出使用相同编码。输出只保存在 Runner 内存中，销毁前应取回需要的内容。
- 工作区相对路径通过 Go `os.Root` 解析。上传使用同目录临时文件并原子替换，单次最多 64 MiB。列目录最多 1000 项，删除仅支持文件和空目录。
- 每个实例最多同时运行 8 个进程组，累计接受 128 个执行 ID。达到上限时新执行的状态为 `rejected`。SSE 单流限速 4 MiB/s，控制请求、文件、事件流分别保留独立并发预算。
- `/healthz` 检查 HTTP 进程，`/readyz` 检查状态库，`/metrics` 提供需要认证的 Prometheus 请求计数。就绪探针不代表某个沙箱可用。

### 配置与信任边界

复制 [kitebox.json](kitebox.json) 并通过 `-config` 指定。每个租户有独立身份、并发实例数 `limit` 和允许的 `profiles`。管理员固定镜像摘要、CPU 毫核、内存和磁盘预算，可指定 `runtime_class`。调用方不能提交任意镜像、宿主路径或特权选项。

| 设置 | 作用 |
|---|---|
| `token_env` | 指向至少 32 字节的独立随机令牌环境变量。调用方使用 Bearer 认证 |
| `identity` | 替代 `token_env`，绑定经 `client_ca` 验证的客户端证书中唯一的 URI SAN |
| `listen`、`cert`、`key` | 监听地址与 PEM 文件路径。非回环地址必须配置服务端 TLS |
| `runner`、`docker_context` | 单机 Runner 绝对路径或相对启动目录的路径，默认使用当前 Docker context。守护进程需要能只读挂载这个文件 |
| `KITEBOX_DB` | 默认为 `.kitebox/state.db`，一个服务实例独占本地磁盘。集群使用共享 PostgreSQL URL |
| `workspace_limit` | 每租户最多保留多少工作区，默认 0。开启后创建时传入 `workspace` 名称，按租户隔离，同名工作区同一时间只挂载一次 |

#### 保留工作区

工作区默认使用临时存储。保留工作区时，Docker 使用具名卷，Kubernetes 使用 PVC。创建或查询沙箱返回的 `workspace_id` 在重挂后保持不变，同名重建会分配新 ID。已使用的卷缺失时，沙箱会以 `workspace_missing` 结束，工作区记录保留供恢复。Docker 普通具名卷没有目录级容量硬限制，仅在可信场景或有独立存储配额时开启。

销毁沙箱后，可调用 `DELETE /v1/workspaces/{name}` 释放工作区。必须携带 `If-Match: "<workspace_id>"`，包括双引号。收到 `409 pending` 时用原 ID 重试，204 表示已释放。缺少请求头返回 428，同名工作区已重建返回 412，此时应停止重试。

#### 升级与运维

从旧版升级时，先备份状态库并停止旧控制服务，再更新控制服务和 Runner。首次启动自动迁移旧库，将已终止沙箱遗留的未决执行标为 `unknown`。旧沙箱可通过查询取得 `workspace_id`。

**普通容器共享宿主内核。** 默认单机配置用于可信作业。运行相互不信任的代码前，应配置并验收 gVisor 或 Kata 等隔离运行时、网络和节点资源限制。不要把 Docker 套接字、控制面令牌或集群管理凭据传入沙箱。每个沙箱是一个信任域，同一沙箱中的进程可以互相影响。

状态库保留实例、执行状态、幂等摘要和关键生命周期审计。命令参数和文件正文不入库。需要长期运行时应按组织要求备份、导出和归档历史记录。

### 开发与验证

| 命令 | 覆盖范围 |
|---|---|
| `make build` | 本机控制服务与 Linux Runner。交叉编译时可设 `RUNNER_ARCH=amd64` 或 `arm64` |
| `make cluster` | 含 Kubernetes 适配器的 Linux 控制服务与 Runner |
| `make test` | 静态检查、Go 竞态检测、SQLite、执行器、认证、集群资源与证书测试 |
| `make test-docker` | 需要本地已存在示例镜像。真实容器执行、文件往返、重启接管、取消、工作区和过期清理 |
| `make test-cluster` | 仅使用 Docker Desktop 的 `docker-desktop` 集群，创建临时命名空间和 PostgreSQL，验证双副本与双向 TLS，退出后清理 |

核心逻辑在 [kitebox.go](kitebox.go)、[store.go](store.go)、[execution.go](execution.go) 和 [http.go](http.go)。运行时适配器与沙箱内执行器在 `internal/`，进程入口在 `cmd/`。内部协议源文件为 [runner.proto](internal/wire/runner.proto)，生成的 Go 文件随源码提供。

### 开源许可证

KiteBox 采用 [Apache License 2.0](LICENSE)。

---

## English

KiteBox is a lightweight sandbox framework for AI agents. Each sandbox provides a Linux environment with a time-limited lease. Your application can start and cancel processes, resume reading output after a disconnect, transfer files, and keep a workspace for later tasks. You choose the model and tools and control the workflow.

[Local quickstart](#local-quickstart) · [OpenAPI specification](docs/openapi.yaml) · [Architecture and trade-offs](docs/architecture.md) · [Kubernetes deployment](docs/kubernetes.md)

The architecture and deployment guides are in Chinese.

| Deployment | Requirements | Best suited for |
|---|---|---|
| Single host (default) | Local Docker CLI and Docker Engine, built-in SQLite in WAL mode | Development and trusted automation |
| Cluster (optional) | Kubernetes, PostgreSQL, a network plugin that enforces NetworkPolicy | Scheduling across nodes or running multiple controller replicas |

The `kiteboxd` controller manages authentication, leases, quotas, and cleanup. Each sandbox runs its own `kitebox-runner`. On Docker, the controller reuses a private Docker exec connection, and the sandbox has no external network access. On Kubernetes, the controller connects directly to the Pod over mutual TLS. Both deployments use the same HTTP API and execution protocol.

### Local quickstart

On Linux or macOS, start a local Docker Engine configured for Linux containers. Install curl, jq, and OpenSSL, then run the commands below from the repository root. Building from source requires Go 1.26+ and Make. Skip `make build` if you already have `bin/kiteboxd` for your host and `bin/kitebox-runner` for Linux.

```sh
make build
image=$(jq -r '.tenants[0].profiles.python.image' kitebox.json)
docker image inspect "$image" >/dev/null 2>&1 || docker pull "$image"
export KITEBOX_TOKEN="$(openssl rand -hex 32)"
./bin/kiteboxd -config kitebox.json &
controller=$!
curl -fsS --retry 5 --retry-connrefused --retry-delay 1 http://127.0.0.1:8090/readyz
```

The controller listens on `127.0.0.1:8090` by default. In the same terminal, create a sandbox with a five-minute lease, upload a file, and use Python to convert its contents to uppercase. The last commands delete the sandbox and stop the controller. Use a fresh idempotency key for each new operation and reuse the original key when retrying it.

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
kill "$controller"
```

The `data` field in the stdout event is Base64-encoded. It decodes to `HELLO KITEBOX` followed by a newline. A successful run returns `state` set to `exited` and `exit_code` set to 0.

Stopping the controller leaves the sandboxes and state database intact. The controller resumes managing existing leases when it restarts. In single-host mode, cleanup of expired sandboxes pauses while the controller is offline.

### API behavior and limits

- Creating a sandbox or starting an execution returns HTTP 202. Wait for `Ready` before using the sandbox and for `Terminated` after requesting deletion. Timestamps are Unix seconds. To renew a lease, send the current `version` and a new `expires_at`. A lease can extend up to 24 hours from creation.
- For the same tenant and target, retry a create or execution request with the same `Idempotency-Key` and parameters to retrieve the original record. Changing the parameters returns 409. Retrying an execution request requires a `Ready` sandbox with a valid lease. If the outcome is unclear, query the original execution ID. KiteBox never replays the command in a new environment.
- Pass the command as an `argv` array. Processes start in `/work`. To use shell syntax, explicitly invoke a shell available in the image. If cancellation reaches the Runner before the start request, it records the execution ID and prevents the command from running. Cancellation and timeouts terminate the running process group. Check the final execution state for the outcome.
- Resume a server-sent events (SSE) stream with `Last-Event-ID`. Each execution retains the most recent 256 KiB or 256 events, whichever limit is reached first. A `gap` event signals missing output. Text and binary output use the same encoding. Retrieve any output you need before deleting the sandbox, since the Runner keeps it only in memory.
- File paths are relative to the workspace and resolved with Go’s `os.Root`. Uploads use a temporary file in the destination directory and replace the target atomically. The upload limit is 64 MiB. A directory listing supports up to 1,000 entries. You can delete files and empty directories.
- Each sandbox can run up to 8 process groups concurrently and accept up to 128 execution IDs over its lifetime. New executions receive the `rejected` state when a limit is reached. Each SSE stream is limited to 4 MiB/s. Control requests, file transfers, and event streams have separate concurrency limits.
- `/healthz` checks the HTTP process. `/readyz` checks the state database. Check the individual sandbox state before running a command. The authenticated `/metrics` endpoint exposes Prometheus request counters.

### Configuration and trust boundaries

Copy [kitebox.json](kitebox.json) and pass its path with `-config`. Each tenant has its own identity, concurrent sandbox `limit`, and allowed `profiles`. Administrators pin image digests, CPU in millicores, memory, and disk budgets. They can also specify a `runtime_class`. Callers cannot supply arbitrary images, host paths, or privileged options.

| Setting | Purpose |
|---|---|
| `token_env` | Names the environment variable containing a unique random token of at least 32 bytes. Clients use Bearer authentication. |
| `identity` | Alternative to `token_env`. Matches the single URI SAN in a client certificate verified against `client_ca`. |
| `listen`, `cert`, `key` | Listen address and paths to the PEM certificate and key. Non-loopback listeners require server TLS. |
| `runner`, `docker_context` | Absolute path to the local Runner or a path relative to the startup directory. The Docker daemon must be able to mount it read-only. The current Docker context is the default. |
| `KITEBOX_DB` | Defaults to `.kitebox/state.db` on local disk for one controller. Cluster replicas share a PostgreSQL connection URL. |
| `workspace_limit` | Maximum retained workspaces per tenant. Defaults to 0. When enabled, pass a `workspace` name at creation. Names are scoped to each tenant, and only one sandbox can mount a workspace at a time. |

#### Retained workspaces

Workspaces are temporary by default. Retained workspaces use Docker named volumes or Kubernetes persistent volume claims (PVCs). The `workspace_id` returned when you create or query a sandbox stays the same across reattachments. Recreating a workspace with the same name assigns a new ID. If previously used storage is missing, the sandbox terminates with `workspace_missing` and the workspace record remains available for recovery. Standard Docker named volumes lack a hard per-directory quota. Use them for trusted workloads or with separate storage quotas.

After the sandbox terminates, release its workspace with `DELETE /v1/workspaces/{name}`. Send `If-Match: "<workspace_id>"`, including the double quotes. On `409 pending`, retry with the original ID. A 204 response confirms release. A missing header returns 428. A 412 response means the name now identifies a new workspace. Stop retrying in that case.

#### Upgrades and operations

Before upgrading, back up the state database and stop the old controllers. Update both the controller and the Runner. On first startup, KiteBox migrates the database and marks unresolved executions in terminated sandboxes as `unknown`. Query an existing sandbox to obtain its `workspace_id`.

**Standard containers share the host kernel.** The default single-host setup is intended for trusted workloads. Before running mutually untrusted code, configure and verify an isolation runtime such as gVisor or Kata, network policies, and node resource limits. Keep Docker sockets, controller tokens, and cluster management credentials out of sandboxes. Each sandbox is a single trust domain. Processes inside it can affect each other.

The database stores sandbox records, execution states, idempotency digests, and key lifecycle audit events. Command arguments and file contents stay out of the database. For long-running deployments, back up, export, and archive records according to your organization’s retention policy.

### Development and testing

| Command | What it does |
|---|---|
| `make build` | Builds the controller for the host and the Runner for Linux. Set `RUNNER_ARCH=amd64` or `RUNNER_ARCH=arm64` to cross-compile the Runner. |
| `make cluster` | Builds the Linux controller with the Kubernetes adapter and the Linux Runner. |
| `make test` | Runs static checks and Go tests with race detection, covering SQLite, the Runner, authentication, Kubernetes resources, and certificates. |
| `make test-docker` | Uses the locally cached example image to test command execution, file transfers, controller restarts, cancellation, retained workspaces, and expiry cleanup in real containers. |
| `make test-cluster` | Uses Docker Desktop’s `docker-desktop` cluster. Creates a temporary namespace and PostgreSQL instance, verifies two controller replicas and mutual TLS, then cleans up. |

The core logic lives in [kitebox.go](kitebox.go), [store.go](store.go), [execution.go](execution.go), and [http.go](http.go). Runtime adapters and the Runner live under `internal/`. The executable entry points are in `cmd/`. The repository includes the [Runner protocol definition](internal/wire/runner.proto) and generated Go files.

### License

KiteBox is licensed under the [Apache License 2.0](LICENSE).

[简体中文](#简体中文) · [Back to top](#kitebox)
