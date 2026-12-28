# KiteBox

[English](README.md) · **简体中文**

KiteBox 是面向 AI Agent 的轻量级沙箱框架，为每个任务提供有租期的 Linux 执行环境。你的应用可以启动和取消进程、断线后续读输出、传输文件，也可以保留工作区供后续任务使用。模型、工具选择和业务编排由应用管理。

[本地启动](#本地启动) · [托管模式](#托管模式) · [Agent 会话](docs/agent-sessions.md) · [API 契约](docs/openapi.yaml) · [架构设计与取舍](docs/architecture.md) · [集群部署](docs/kubernetes.md)

| 部署方式 | 依赖 | 适用场景 |
|---|---|---|
| 默认单机 | 本地 Docker CLI、Docker Engine、内置 SQLite WAL | 可信自动化与开发 |
| 可选集群 | Kubernetes、PostgreSQL、具备策略执行能力的网络插件 | 需要跨节点调度或多副本控制服务的环境 |

控制服务 `kiteboxd` 负责认证、租约、配额与回收。每个环境运行独立的 `kitebox-runner`。Docker 默认禁网。控制服务用 CLI 管理容器，在本机 Unix 套接字上复用 Docker Engine 的 exec 通道，省去每个沙箱常驻的 CLI 进程。远程上下文、指定 `DOCKER_API_VERSION` 或不支持直连时仍使用 CLI。集群路径使用双向 TLS 直连 Pod。两种方式共用 HTTP 接口和执行协议。

## 本地启动

在 macOS 或 Linux 上启动本机 Docker Engine（Linux 容器），准备 curl、jq 和 OpenSSL。运行[安装脚本](install.sh)即可启动控制服务。

```sh
curl -fsSL https://raw.githubusercontent.com/zonemeen/kitebox/main/install.sh | sh
export KITEBOX_TOKEN="$(cat "$HOME/.kitebox/token")"
```

新安装会选择 GitHub Releases 最新正式版并校验 SHA-256，安装到 `~/.kitebox`，准备 Python 镜像并等待 `http://127.0.0.1:8090` 就绪。用脚本输出的 `kill` 命令停止服务。再次运行默认复用程序、配置和令牌。默认 Docker 配置适用于可信代码。

**使用本仓库的 v1.1.1 功能**时，请参考[本地构建、升级和回退](docs/operations.md)。下方两个固定版本的 SDK 下载链接适合已发布的 v0.1.0 基础接口。

<details>
<summary>手动安装或从源码构建</summary>

到 [GitHub Releases](https://github.com/zonemeen/kitebox/releases/latest) 下载 `kitebox-系统-架构.tar.gz`，解压后进入同名目录。macOS 选 `darwin`，Linux 选 `linux`，Apple 芯片或 64 位 ARM 选 `arm64`，Intel 或 AMD 选 `amd64`。

压缩包包含控制服务、Linux Runner 和默认配置，无需安装 Go。从源码构建时，在仓库根目录先运行 `make build`（需要 Go 1.26+ 和 Make）。

```sh
image=$(jq -r '.tenants[0].profiles.python.image' kitebox.json)
docker image inspect "$image" >/dev/null 2>&1 || docker pull "$image"
export KITEBOX_TOKEN="$(openssl rand -hex 32)"
./bin/kiteboxd -config kitebox.json &
controller=$!
curl -fsS --retry 5 --retry-connrefused --retry-delay 1 http://127.0.0.1:8090/readyz
```

手动启动后可用 `kill "$controller"` 停止服务。

</details>

### Python 和 TypeScript SDK

在启动服务的终端中选择一种 SDK。两者都读取 `KITEBOX_TOKEN`，默认连接 `http://127.0.0.1:8090`。连接远端时设置 `KITEBOX_URL`，例如 `https://sandbox.example.com`，省略 `/v1`。令牌只保留在应用服务端。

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

`create` 默认使用 `python` 规格，租期 300 秒，等待沙箱就绪后返回。用 `run(argv)` 执行其他命令，默认超时 30 秒。结果包含 `state`、`stdout`、`stderr` 和退出码（Python 为 `exit_code`，TypeScript 为 `exitCode`）。用 `write_file` / `read_file` 或 `writeFile` / `readFile` 传输字节。示例结束时会回收沙箱。

### 多轮 Agent 会话（当前源码）

以下能力需要同版本的控制服务、Runner 和 SDK。完整用法见 [Agent 会话与恢复](docs/agent-sessions.md)。

```python
from kitebox import Sandbox

with Sandbox.create() as box:
    job = box.start(["cat"], interactive=True)
    job.write("hello\n", eof=True)
    result = job.wait()
    print(result.stdout, result.exit_code, result.output_truncated)
```

保存沙箱和执行 ID 后，用 `Sandbox.connect(box_id).execution(run_id)` 恢复任务，`events(after=seq)` 从最后处理的序号继续。创建和执行可以显式传入幂等键。两套 SDK 支持续租、取消、暂停恢复、PTY、文件快照、克隆和一次性预热池。快照只包含普通文件。暂停作用于命令进程组，租约和超时继续计时，带常驻服务的规格不支持暂停。

创建或启动命令两次都未能确认时，使用 `SubmissionError` 中的原键和相同参数重试。两套 SDK 都提供 `Sandbox.list()` 和 `Sandbox.metrics()`。服务入口由 `box.port_url(port)` 或 `box.portUrl(port)` 生成，访问时另加认证头。

### 运行示例

安装对应 SDK 后，在仓库根目录运行 [examples](examples/) 中的示例。`run_code` 默认输出 `55`，也可以把 Agent 生成的 Python 代码作为第一个参数传入。`file_processing` 上传订单 CSV，在沙箱中计算总额并取回 `{"total": 22}`。

```sh
# Python
python3 examples/python/run_code.py
python3 examples/python/file_processing.py

# TypeScript
pnpm dlx tsx examples/typescript/run_code.ts
pnpm dlx tsx examples/typescript/file_processing.ts
```

### curl 示例

默认监听 `127.0.0.1:8090`。在同一终端创建一个租期为 5 分钟的沙箱，上传文件，用 Python 将内容转为大写，然后销毁沙箱。每轮使用新的幂等键，重试同一次请求时沿用原键。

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

输出流中 stdout 的 `data` 为 Base64，解码结果是 `HELLO KITEBOX` 和换行。正常结束时 `state` 为 `exited`，`exit_code` 为 0。停止控制服务不会清空实例或状态库，重启后会接管原租约。新沙箱的 Runner 在控制服务离线期间仍会按已确认的租约退出。

## 使用约定

- 创建和执行返回 HTTP 202。创建后等待 `Ready`，删除后等待 `Terminated`。时间戳为 Unix 秒。续租提交当前 `version` 和新的 `expires_at`，从创建算起最长 24 小时。版本过旧或等待数据库锁期间租约已到期，返回 409。
- 同一租户对同一目标重试创建或执行请求时，沿用原 `Idempotency-Key` 和参数即可获取原记录，沙箱终止后在历史保留期内仍可查询。参数变化返回 409。新执行要求沙箱处于 `Ready` 且租约有效。常驻服务异常（`service_unhealthy`）时，只要租约有效且 Runner 可达，仍可查询、取消已有执行或续读事件流。
- `argv` 是参数数组，默认工作目录是 `/work`。需要 shell 语义时由调用方明确选择镜像中提供的 shell。取消先于启动到达时，Runner 会记住该执行 ID，迟到的命令不会运行。运行中取消或超时会终止命令进程组，实际结果以执行终态为准。
- SSE 使用 `Last-Event-ID` 续读。无输出时通过注释保活，不占用事件序号。运行中和最近完成的 16 个命令各保留最近 256 KiB 或 256 个事件。淘汰会报告 `gap`，SDK 继续获取终态并标记输出截断。
- 输出只保存在 Runner 内存中，请在它退出前取回所需输出。控制服务会在租约最后两秒和回收前补查未决执行，仍无法确认的结果记为 `unknown`，不会自动重跑命令。
- 工作区相对路径通过 Go `os.Root` 解析。上传使用同目录临时文件并原子替换，单次最多 64 MiB。列目录最多 1000 项，删除仅支持文件和空目录。
- 每个实例最多同时运行 8 个进程组，默认累计接受 128 个执行 ID，规格的 `execution_limit` 可设为 1–4096。达到上限时新执行的状态为 `rejected`，`reason` 区分并发与累计上限。SSE 单流限速 4 MiB/s，控制请求、文件、事件流分别保留独立并发预算。
- `/healthz` 检查 HTTP 进程，`/readyz` 检查状态库，`/metrics` 提供需要认证的 Prometheus 请求计数。就绪探针不代表某个沙箱可用。

## 配置与信任边界

复制 [kitebox.json](kitebox.json) 并通过 `-config` 指定。每个租户有独立身份、并发实例数 `limit` 和允许的 `profiles`。管理员固定镜像摘要、CPU 毫核、内存和磁盘预算，可指定 `runtime_class`。调用方不能提交任意镜像、宿主路径或特权选项。

| 设置 | 作用 |
|---|---|
| `token_env` | 指向至少 32 字节的独立随机令牌环境变量。调用方使用 Bearer 认证 |
| `identity` | 替代 `token_env`，绑定经 `client_ca` 验证的客户端证书中唯一的 URI SAN |
| `listen`、`cert`、`key` | 监听地址与 PEM 文件路径。非回环地址必须配置服务端 TLS |
| `runner`、`docker_context` | 单机 Runner 绝对路径或相对启动目录的路径，默认使用当前 Docker context。守护进程需要能只读挂载这个文件 |
| `KITEBOX_DB` | 单机默认使用 `.kitebox/state.db`，托管模式默认使用 `.kitebox/hosted.db`。每个本地库由一个控制服务独占。集群使用共享 PostgreSQL URL |
| `history_retention_days` | 顶层设置，默认 0 永久保留。1–36500 天后清理终止实例、执行、幂等及审计记录。清理后旧幂等键会视为新操作 |
| `workspace_limit` | 每租户最多保留多少工作区，默认 0。开启后创建时传入 `workspace` 名称，按租户隔离，同名工作区同一时间只挂载一次 |
| `workspace_retention_days` | 顶层配置。0 默认永久保留。设为 1–36500 后，确认卸载时开始计时，重新挂载清零。过期后自动删除空闲卷，与历史记录清理相互独立 |

### 托管模式

[托管配置](deploy/hosted.json)适用于专用 Linux Docker 主机。先[安装 gVisor](https://gvisor.dev/docs/user_guide/install/) 并在 Docker 中注册 `runsc`，确认 cgroup v2 支持 CPU、内存和 PID 限制。需要从当前源码构建，v0.1.0 发布包不包含此模式。验收测试需要 Python 3.10+。

```sh
docker pull "$(jq -r '.tenants[0].profiles.python.image' deploy/hosted.json)"
make test-hosted
export KITEBOX_TOKEN="$(openssl rand -hex 32)"
./bin/kiteboxd -config deploy/hosted.json
```

- `hosted: true` 会在监听前用每个镜像启动临时容器。Runner 在预检和实际启动时都要求内核版本以 `-gvisor` 结尾，且只有回环接口。连接时还会核对 Docker 的运行时、网络和资源配置。缺少 runsc 时拒绝启动。此模式不接受 Kubernetes 配置。
- 只允许 `network: "none"`，禁用端口代理、额外挂载、自定义 seccomp 和持久工作区。使用独立状态库，避免与开发环境共用数据。
- 每个租户需配置独立身份、并发数 `limit` 和资源总额 `quota`。按创建时的规格累计 `cpu_millis`、`memory_mib` 和 `storage_mib`（工作目录、`/tmp` 和额外内存盘）。示例每个沙箱预留 1 核、256 MiB 内存和 96 MiB 存储，总预算允许两个同时运行。超额返回 HTTP 429，回收到 `Terminated` 后归还。其他部署可选用同样的配额。
- 示例仅监听本机。上线前在实际节点复跑验收，核实运行时来源、节点总容量和入口的 TLS、鉴权与限流。内核标识检查可以发现配置错误，无法证明宿主可信。

### 可选的环境规格

按需将下列字段合并到 [kitebox.json](kitebox.json) 的租户 Profile 中。创建时会保存规格快照，后续修改只影响新沙箱。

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

- **受控出网**可选[独立的 Docker 内部网络和 HTTPS 代理](docs/agent-sessions.md#docker-受控出网)。只有通过网络检查的单机规格可以启用 `https_proxy`。
- **网络**默认使用 `none`。Docker 加入已有的 `web` 网络。共享网桥可能允许出网和成员互访，建议使用专用网络并通过防火墙或代理限制目的地址。Kubernetes 设置 `kitebox.io/network=web` 标签。在[默认隔离策略](deploy/isolation.yaml)之外应用[出网策略示例](deploy/egress.yaml)，可放行集群 DNS 和排除指定网段后的 IPv4 TCP 443。
- **服务端口**默认关闭。让服务在沙箱内监听 `127.0.0.1`，启动后向 `/v1/sandboxes/{box}/ports/4500/` 发送带认证的 HTTP 请求或 WebSocket 握手。Runner 通过原有私有通道转发后续路径和查询参数，无需发布宿主端口或创建 Kubernetes Service。连接最晚在建立时的租约截止时间关闭，续租后重连可使用新期限。沙箱响应中的 `ports` 列出允许的端口，范围为 1024–65535，保留 8443。代理移除控制面认证头和 Cookie。上游需要单独认证时，用 `X-KiteBox-Service-Authorization` 指定其 Authorization 值。
- **运行环境**的工作目录、默认 HOME 和文件接口根目录由 `work_dir` 统一指定，默认 `/work`。UID 默认 65532，GID 默认跟随 UID。重挂工作区时应保持一致。`tmp_mib` 设置 `/tmp` 容量，默认 32 MiB。额外挂载可以指定独立内存盘容量，也可以只读挂载已有 Docker 卷或 PVC。路径必须为绝对路径且互不嵌套。`env` 会出现在规格快照和 Runner 参数中，仅用于非敏感配置。
- **嵌套隔离**默认沿用运行时的 seccomp 策略。可选的 [bubblewrap 配置](deploy/bwrap.json) 需要宿主支持非特权用户命名空间，并允许相应操作。Docker 从控制服务启动目录解析相对路径。Kubernetes 需要在每个候选节点的 kubelet seccomp 目录下预置同名文件。此配置增加了允许的系统调用，启用前请在目标运行时评估。

### 常驻服务与应用就绪

将以下字段加入示例 `python` 规格即可随沙箱启动一个预览服务。`services` 定义进程和探针，`ports` 独立授权代理访问。仅供沙箱内部使用的服务可以不加入 `ports`。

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

- Runner 在工作目录执行前台命令，随沙箱关闭进程组。服务名称和探测端口在规格内各自唯一。控制服务重启不会重复启动这些进程，普通执行命令也不会自动重放。
- 只有全部服务通过检查，沙箱才进入 `Ready`。探针连接 `127.0.0.1`，默认检查 TCP 连接。指定 `http_path` 后改用 HTTP GET，只接受 2xx，禁止重定向。启动时限默认 30 秒，最长 120 秒。
- 就绪后每次探测限时 1 秒，间隔 1 秒。首次失败暂停服务访问，控制服务在下次采样时标记 `Unavailable`。连续失败 3 次、进程退出或启动超时触发重启。`restart_limit` 是每个服务在本次沙箱生命周期内的重启上限，范围 0–10，默认 0。重试从 1 秒开始退避，每次翻倍，最多等待 16 秒。次数耗尽后沙箱以 `service_failed` 回收。
- `GET /v1/sandboxes/{box}` 返回最近一次 `health` 采样。`checked_at` 是采样时间，`startup_ms` 是从创建到首次就绪的估算耗时，创建时间精度为秒。`services` 列出每个服务的状态、故障原因、重启次数和本次启动到探针通过的耗时。沙箱 CPU 累计用时与当前内存取自 cgroup v2，服务 CPU 和 RSS 只统计主进程，无法采集时省略。`/metrics` 按租户公开这些指标，无需逐个访问 Runner。

### 控制服务离线与续租

新沙箱的 Runner 在已确认的截止时间自行退出。Docker 随后删除容器，Kubernetes 的 Pod 对象、配额及工作区占用由控制服务恢复后清理。该机制依赖 Runner 和宿主时钟正常工作。需要独立强制截止时仍应使用运行时提供的限制。

控制服务先持久化续租，再向 Runner 发送签名确认。若返回 503，续租可能已经写入。先重新查询 `version` 和 `expires_at`，再用当前版本重试相同目标时间。未收到新期限的 Runner 仍按原期限退出。升级前已有的沙箱沿用原租约机制。

### 保留工作区

工作区默认使用临时存储。保留工作区时，Docker 使用具名卷，Kubernetes 使用 PVC。创建或查询沙箱返回的 `workspace_id` 在重挂后保持不变，同名重建会分配新 ID。已使用的卷缺失时，沙箱会以 `workspace_missing` 结束，工作区记录保留供恢复。Docker 普通具名卷没有目录级容量硬限制，仅在可信场景或有独立存储配额时开启。

即使沙箱历史已清理，也可用 `GET /v1/workspaces`、`Sandbox.list_workspaces()` 或 `Sandbox.listWorkspaces()` 查询卷 ID、状态和可选到期时间。删除前核对原 ID，用 `Sandbox.delete_workspace(name, workspace_id)` 或 `Sandbox.deleteWorkspace(name, workspaceId)` 释放空闲卷。

直接调用 `DELETE /v1/workspaces/{name}` 时必须携带 `If-Match: "<workspace_id>"`，包括双引号。控制服务会定期重试已受理的删除。收到 `409 pending` 时用原 ID 重试，204 表示已释放。缺少请求头返回 428，同名工作区已重建返回 412，此时应停止重试。

### 升级与运维

先停止写入和旧控制服务，备份状态库及工作区，再更新控制服务和 Runner。首次启动自动迁移旧库，将已终止沙箱遗留的未决执行标为 `unknown`。详见[升级、回退和验收](docs/operations.md)。

**普通容器共享宿主内核。** 默认单机配置用于可信作业。运行相互不信任的代码前，应配置并验收 gVisor 或 Kata 等隔离运行时、网络和节点资源限制。不要把 Docker 套接字、控制面令牌或集群管理凭据传入沙箱。每个沙箱是一个信任域，同一沙箱中的进程可以互相影响。

状态库保留实例、执行状态、幂等摘要和关键生命周期审计。规格快照包含常驻服务的启动参数，禁止填入密钥。临时执行的命令参数和文件正文不入库。需要长期运行时应按组织要求备份、导出和归档历史记录。

## 开发与验证

| 命令 | 覆盖范围 |
|---|---|
| `make build` | 本机控制服务与 Linux Runner。交叉编译时可设 `RUNNER_ARCH=amd64` 或 `arm64` |
| `make release` | 在 `dist/v1.1.1/` 生成四个单机压缩包、两个 SDK 安装包和 SHA-256 校验清单。另需 uv、Node.js 22.13+ 和 pnpm 11.9.0 |
| `make test-release` | 在临时目录安装发行包，验证两套 SDK、校验失败、升级备份与配置保留。需要 sqlite3 |
| `make test-compat` | 比对 v0.1.0 契约，演练 SQLite 升级、回退、旧 Runner 和旧 SDK |
| `make test-postgres` | 临时 PostgreSQL 双连接池并发、幂等、回收与备份恢复 |
| `make test-faults` | 强制停止临时控制服务和测试容器，验证恢复后执行状态、游标与副作用 |
| `make test-sdk` | 从源码构建并启动临时控制服务，验证两套 SDK 的断线恢复、交互、配额、工作区和文件快照 |
| `make test-egress` | 在临时隔离网桥上测试代理白名单及配置拒绝 |
| `make eval` | 用真实 Docker 和临时控制服务跑 [Agent 工作流评测](docs/agent-sessions.md#agent-工作流评测)，生成 `dist/eval.json`，同环境同负载下对比六项指标 |
| `make eval-soak` | 默认在同一控制进程上运行 6 小时，验证并发流、资源回收、内存和文件描述符。短跑用 `KB_ROUNDS=12 make eval-soak`，详见[长稳与并发评测](docs/agent-sessions.md#长稳与并发评测) |
| `make eval-agent` | 手动运行[真实模型评测](docs/agent-sessions.md#真实模型评测)，通过已登录 ChatGPT 的 Codex CLI 使用 `gpt-6.2-sol`、`high` 档。六个场景各三次，消耗 Codex 套餐额度。CI 不调用模型。报告见 `dist/eval-agent.json` |
| `make bench` | 运行幂等基准和可调并发的 Docker 混合负载，见[验证方法](docs/agent-sessions.md#自动化验证) |
| `./tests/sdk.sh` | 在已安装两个 SDK 的环境中，使用运行中的控制服务验证命令、文件、超时和回收 |
| `make cluster` | 含 Kubernetes 适配器的 Linux 控制服务与 Runner |
| `make test` | 静态检查、Go 竞态检测和评测逻辑单元测试。需要 Python 3.10+，仅使用标准库 |
| `make test-docker` | 需要本地已存在示例镜像。真实容器执行、文件往返、重启接管、取消、工作区、应用恢复和离线到期回收 |
| `make test-hosted` | 用真实 runsc 验证回环网络、资源限制、跨租户隔离、配额拒绝和释放 |
| `make test-cluster` | 仅使用 Docker Desktop 的 `docker-desktop` 集群，创建临时命名空间和 PostgreSQL，验证双副本、服务恢复与双向 TLS，退出后清理 |
| `make test-isolation` | 显式指定 `KITEBOX_TEST_CONTEXT`，在两个临时命名空间中验证 CNI 入站与出站规则 |

核心逻辑在 [kitebox.go](kitebox.go)、[store.go](store.go)、[execution.go](execution.go) 和 [http.go](http.go)。运行时适配器与沙箱内执行器在 `internal/`，进程入口在 `cmd/`。内部协议源文件为 [runner.proto](internal/wire/runner.proto)，生成的 Go 文件随源码提供。

## 开源许可证

KiteBox 采用 [Apache License 2.0](LICENSE)。

[返回顶部](#kitebox)
