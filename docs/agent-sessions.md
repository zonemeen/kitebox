# Agent 会话与恢复

以下接口使用 v1.1.1 源码中的控制服务、Linux Runner 和 SDK。v0.1.0 发布包只提供基础接口。旧沙箱可以继续使用原有功能，使用新特性时请新建沙箱。安装本地构建包、备份和回退步骤见[升级与验收](operations.md)。

```sh
make build
export PYTHONPATH="$PWD/sdk/python"
pnpm --dir sdk/typescript install --frozen-lockfile
pnpm --dir sdk/typescript run build
```

按[本地启动说明](../README.zh-CN.md#本地启动)准备镜像、令牌和服务。以下 TypeScript 导入路径相对于仓库根目录。

## 保存调用凭据

先在应用中保存代表一次操作的随机幂等键。重试同一操作时提供同一个键和相同参数。每个新的操作使用新的键。收到响应后保存沙箱 ID 和执行 ID。处理完一个事件再保存其序号。这样即使调用进程重启，也可以继续处理原执行。

```python
from uuid import uuid4
from kitebox import Sandbox

key = uuid4().hex
with Sandbox.create(ttl_seconds=600) as box:
    box.write_file("project/input", b"abc")
    job = box.start(["sh", "-c", 'cat input; echo "$SUFFIX"; cat'],
                    cwd="project", env={"SUFFIX": "!"}, interactive=True,
                    idempotency_key=key)
    job.write("done\n", eof=True)
    for event in job.events():
        if event.stream in ("stdout", "stderr"):
            print(event.data.decode(errors="replace"), end="")
    result = job.wait()
    print(result.state, result.exit_code, result.output_truncated)
```

```ts
import { Sandbox } from './sdk/typescript/dist/index.js'
import { randomUUID } from 'node:crypto'

const box = await Sandbox.create({ ttlSeconds: 600 })
try {
  const job = await box.start(['cat'], { interactive: true, idempotencyKey: randomUUID() })
  await job.write('done\n', true)
  for await (const event of job.events()) {
    if (event.stream === 'stdout') process.stdout.write(event.data)
  }
  const result = await job.wait()
  console.log(result.state, result.exitCode, result.outputTruncated)
} finally {
  await box.close()
}
```

如果需要在另一个进程中接管会话，请在交接前保持沙箱存活。Python 的 `with` 退出时会销毁沙箱。示例中的 `wait()` 从头读取尚可回放的输出，只需要实时事件时可直接使用流的 `result` 事件。

| 操作 | Python | TypeScript |
|---|---|---|
| 分页查询本租户沙箱 | `Sandbox.list(limit=20, offset=0)` | `await Sandbox.list({limit: 20, offset: 0})` |
| 查询保留工作区 | `Sandbox.list_workspaces()` | `await Sandbox.listWorkspaces()` |
| 删除已卸载的工作区 | `Sandbox.delete_workspace(name, workspace_id)` | `await Sandbox.deleteWorkspace(name, workspaceId)` |
| 读取 Prometheus 文本 | `Sandbox.metrics()` | `await Sandbox.metrics()` |
| 接管已有沙箱 | `Sandbox.connect(box_id)` | `await Sandbox.connect(boxId)` |
| 获取服务入口，另加认证头 | `box.port_url(4500)` | `box.portUrl(4500)` |
| 续租至至少从现在起 600 秒 | `box.renew(600)` | `await box.renew(600)` |
| 查询状态与执行余额 | `box.info()`、`box.budget()` | `await box.info()`、`await box.budget()` |
| 取回任务 | `job = box.execution(run_id)` | `const job = box.execution(runId)` |
| 从游标后续读 | `job.events(after=seq)` | `job.events(seq)` |
| 请求取消并确认结果 | `job.cancel()`、`job.wait()` | `await job.cancel()`、`await job.wait()` |
| 交互终端 | `box.start(["sh"], pty=True)` | `await box.start(['sh'], { pty: true })` |
| 调整行列 | `job.resize(36, 96)` | `await job.resize(36, 96)` |
| 暂停与恢复 | `box.pause()`、`box.resume()` | `await box.pause()`、`await box.resume()` |

- 创建沙箱和启动命令遇到连接中断、不完整响应或 502/503/504 时，用同一幂等键补发一次。两次都无法确认时，`SubmissionError` 会保留原键，包括 SDK 自动生成的键。Python 取 `idempotency_key`，TypeScript 取 `idempotencyKey`，恢复时保持所有参数和该键不变。
- 事件流每 15 秒静默保活，SDK 连续约 30 秒收不到数据时断开，默认从最后收到的序号重连两次。仍无法确认时，`StreamError` 携带执行 ID 和游标，Python 字段为 `execution_id`、`last_event_id`，TypeScript 为 `executionId`、`lastEventId`。用原 ID 核实状态，避免重复运行有副作用的命令。
- Runner 对每次执行保留最近 256 KiB 或 256 个事件。运行中的命令与最近完成的 16 个命令保留回放缓冲，较早命令保留摘要和结果。输出淘汰产生 `gap`。SDK 的 `wait` 和 `run` 默认合计收集最多 1 MiB 可用输出，可用 `max_output_bytes`、`maxOutputBytes` 调整。截断、历史输出缺失或只能取回终态时会标记截断。需要完整大文件时把产物写入工作区。沙箱关闭后只保留执行元数据。
- `stdin` 可提供初始字符串或字节，默认写完关闭。加 `interactive` 后用 `write` 继续写入，最后发送 EOF。初始输入及每次写入各限 32 KiB，JSON 整体限 64 KiB。每个任务最多排队 8 次写入，204 表示入队，输入请求不自动重试。PTY 默认 24 行 80 列，标准错误合并到标准输出，EOF 发送 Ctrl-D。
- `cwd` 必须为工作区内已有的相对目录。`env` 只影响这次执行的进程。覆盖 `PATH` 时，Runner 在该路径中查找命令名，相对条目以本次命令的工作目录为准。控制服务不保存命令、输入和临时环境变量正文。避免向沙箱注入长期凭据。
- `Paused` 暂停 Runner 管理的命令进程组。租期、命令超时和配额占用继续，仍可查询、续读、取消、续租、销毁。暂停期间禁止新命令、新文件操作和新端口代理连接。已有连接和脱离进程组的进程不受暂停保证。配置常驻服务的沙箱不支持暂停。暂停与恢复需要当前版本，控制服务先提交期望状态，再签名通知 Runner。收到 503 后应重新查询状态并重试目标操作。

## 工作区、文件快照和预热

- 创建时用 `workspace` 指定已授权的持久工作区名称。沙箱终止后可用 `box.release_workspace()` 或 `await box.releaseWorkspace()` 释放，SDK 从原沙箱记录读取工作区身份，使用 If-Match。即使调用进程退出，控制服务也会定期继续已受理的删除。工作区一旦删除，数据不可恢复。
- 沙箱历史清理后，可用 `GET /v1/workspaces` 或上表的工作区查询方法找回 `name`、`workspace_id` 和状态。只删除已确认身份的 `idle` 工作区。若已进入 `deleting`，可用原 ID 重试。收到 412 表示同名工作区已经重建。两种列表默认每页 50 项，最大 100，`offset` 从 0 开始。
- `list_files` / `listFiles`、`remove_file` / `removeFile` 用于列表和删除。目录上传使用 `upload_dir(local, path)` / `uploadDir(local, path)`，下载使用 `download_dir(local, path)` / `downloadDir(local, path)`。下载目标目录须不存在。上传逐个文件写入，失败时先前的成功写入会保留。
- `snapshot(path)` 把普通文件读入 SDK 进程内的字节映射。`restore(files, path)` 逐文件覆盖，保留其他文件。`clone()` 以相同规格名称创建新沙箱并恢复文件。请在写入停止后调用。快照最多 64 MiB、1000 个条目，拒绝符号链接和特殊文件。文件快照不保留空目录、权限、时间戳、运行中的进程和内存。需要跨任务直接复用完整文件系统时选保留工作区。
- Python 使用 `with SandboxPool(2) as pool`。TypeScript 先创建 `const pool = new SandboxPool(2)`，在 `try` 中执行 `await pool.fill()`，在 `finally` 中执行 `await pool.close()`，这样即使预热中途失败也能回收已创建的沙箱。预热池按当前租户、单一规格创建 1–16 个一次性沙箱。取出时调用 `take()`，用后由调用方关闭，手动 `fill()` 补充，空池按需新建。预热实例会占用配额并消耗租期，池关闭只清理未取出的沙箱。建议由一个调度者串行管理池。

## 配置与验证

| 位置 | 配置与行为 |
|---|---|
| Profile 的 `execution_limit` | 每个沙箱可接受 1–4096 个不同执行 ID，默认 128，续租不重置。并发上限为 8。`rejected` 的 `reason` 区分 `execution_limit` 与 `concurrency_limit`。临时并发拒绝后用新键重新申请，已拒绝的键始终返回原结果 |
| 顶层 `history_retention_days` | 默认 0，永久保留。设为 1–36500 后，从确认终止开始计时，每分钟最多清理 100 个沙箱及相关执行、幂等键和审计。迁移旧终态记录从升级时开始计时。清理后重用旧键会创建新任务。先按需导出审计数据。活跃实例和保留工作区独立管理 |
| 顶层 `workspace_retention_days` | 默认 0，永久保留。设为 1–36500 后，从确认卸载时间 `idle_since` 计算 `expires_at`。每个控制器每分钟最多认领 16 个到期空闲卷。再次挂载清除计时。旧版空闲卷从迁移时计时，后来开启或缩短保留期可能立即回收已过期卷。启用前先备份数据 |

### Docker 受控出网

仅在单机可信模式启用。运行 `./deploy/proxy.sh kb-packages`，把它打印的两个字段合并到目标 Profile。脚本需要支持隔离网关和多网络容器的 Docker Engine。默认策略见 [squid.conf](../deploy/squid.conf)，只放行到指定包仓库域名的 CONNECT 443。第二个脚本参数可以指定自有 Squid 配置的绝对路径。代理使用单独的外网桥，沙箱只接入 IPv4 内部隔离网桥。网桥不符合要求时拒绝启动。

```json
{"network": "kb-packages", "https_proxy": "http://kb-packages-proxy:3128"}
```

同网桥成员可以互访，按信任域分别部署网络和代理。代理校验 CONNECT 目标，不解密 TLS，不审核路径与包内容。私有解析或合成 DNS 地址可能被拒绝。Hosted 禁用出网，Kubernetes 继续使用独立的 [NetworkPolicy](kubernetes.md)。所有关联沙箱终止后按脚本输出停止代理并删除两张网桥。

### 自动化验证

- `make test` 运行静态检查、竞态与 OpenAPI 路由测试。`make test-docker` 和 `make test-sdk` 使用默认 Python 镜像，后者自动建立临时控制服务和数据库，验证幂等、断流恢复、交互和文件操作。
- `make test-postgres test-faults test-compat` 验证双连接池并发、备份恢复、控制服务异常退出、实例丢失、旧版 API 和 SDK。兼容测试需要本地存在 `v0.1.0` 标签。
- `make test-egress` 用临时内部网络和本地回显服务验证代理允许与拒绝规则。它需要可用的测试网段 192.0.2.0/24 和已固定摘要的 Squid 镜像。`KB_TEST_PUBLIC_EGRESS=1 make test-egress` 另用 HTTPS HEAD 验证 PyPI，推送到 main 时 CI 开启此检查。若 Docker DNS 将目标解析到 198.18.0.0/15 等合成网段，Squid 会拒绝，需在使用真实公网解析的测试节点验收。
- `make bench` 测试数据库幂等重试和已缓存镜像的并发 Docker 任务。用 `KB_CONCURRENCY=4 KB_ROUNDS=3 KB_COMMANDS=160 make bench` 测试长会话。每箱可设 `KB_STREAMS=1…8` 条并发流，总流数最多 128。`KB_UPLOAD_MIB=1…48` 指定每箱上传和回读的数据量，同时最多 8 组传输。每箱最多 4093 条短命令，另有两次采样和一次取消任务。
- 报告列出创建受理、就绪、首个 stdout、上传期间的续租、取消受理与退出、文件传输、销毁的样本数和 P50/P95/P99。cgroup v2 内存包含采样命令本身。控制服务和 Docker CLI 的 RSS 分开报告，多个进程的共享页可能重复计入。任务失败时测试返回非零退出码，增大并发前先检查宿主容量。

### Agent 工作流评测

准备 Go 1.26、Python 3.10+、本地 Docker（cgroup v2）和仓库指定的 Python 镜像。评测只使用标准库和源码 SDK，每次创建独立的临时数据库、端口与令牌，无需模型密钥。

```sh
docker pull "$(jq -r '.tenants[0].profiles.python.image' kitebox.json)"
make eval
# 可选，在固定机器上扩大样本。重复同一命令即可与首轮比较。
KB_REPORT=dist/eval-capacity.json KB_CONCURRENCY=10 KB_STREAMS=3 KB_ROUNDS=5 \
  KB_COMMANDS=15 KB_UPLOAD_MIB=8 KB_PROBES=100 make eval
```

- 评测先创建有缺陷的 Python 项目，验证失败，修复后重测并重挂工作区。再检查单箱连续 500 条命令、提交响应丢失和断流恢复、8 MiB 文件完整性与输出截断、两租户同名工作区与幂等键隔离、并发续租和取消、控制服务异常退出、实例丢失及租约到期。功能失败立即返回非零。要求已执行的检查全部通过，副作用不重复，租户间无越权，收尾时临时库无活跃实例或工作区，Docker 无本次容器或卷。
- 默认报告为 `dist/eval.json`，含逐项结果、耗时、样本数、均值、P50/P95/P99、运行环境和警告。首次通过会保留同目录的 `eval-baseline.json`，后续不会自动更新。可用 `KB_REPORT` 区分不同负载，用 `KB_BASELINE` 指向已通过的历史报告。只在环境和负载匹配时计算 `change_percent`。固定机器复测时保持其他负载一致。共享 CI 运行功能检查和绝对指标，上传报告。
- 工作流或长稳测试失败时，评测会根据临时数据库中的 ID 尝试清理本次资源。若能读取状态，报告用 `at_failure` 记录失败现场，`remaining` 记录清理后复查结果。清理或复查失败会另记 `cleanup_error`，保留原始错误。失败报告不会用作基线。
- 租约按整秒到期，控制服务每秒扫描一次。为减少启动时点造成的偏差，`make eval` 在一秒过半时启动用于测量的控制服务，并把目标偏移量记入负载参数。跨版本对比时，应使用同一份评测脚本分别运行两版程序。看到相对告警后，先用原版本重复测量，核实机器本身的波动。
- 预警目标为首输出 P95 ≤ 100 ms，续租和取消受理 P95 各 ≤ 200 ms，预热并关闭沙箱后控制进程 RSS ≤ 32 MiB，Runner 平均增量 ≤ 16 MiB，到期回收 P99 ≤ 30 s。超过目标或较基线上升超过 20% 时写入 `warnings`，保留功能检查结果。回收从 `expires_at` 量至确认终态且 Docker 容器消失。内存增量使用同镜像休眠容器和就绪沙箱的 cgroup 对照。默认只做 4 次对照和到期检查，小样本 P99 等于最大值。正式比较建议 `KB_PROBES=100` 或更高。

### 长稳与并发评测

`make eval-soak` 复用相同的混合负载和临时数据库，整个过程只启动一次控制服务。Linux 从 `/proc` 统计文件描述符，macOS 需要 `lsof`。

```sh
# 短跑，CI 用 12 轮覆盖采样窗口
KB_ROUNDS=12 KB_CONCURRENCY=2 KB_STREAMS=2 KB_COMMANDS=4 make eval-soak
# 持续 6 小时，每 30 秒开始一轮
KB_SOAK_SECONDS=21600 KB_SOAK_INTERVAL=30 KB_STREAMS=2 make eval-soak
# 在容量足够的专用机器上逐步加压，最多 64 个沙箱、128 条并发流
KB_REPORT=dist/eval-stress.json KB_ROUNDS=16 KB_CONCURRENCY=64 KB_STREAMS=2 make eval-soak
```

- `KB_ROUNDS` 与 `KB_SOAK_SECONDS` 二选一。默认 6 小时，间隔 30 秒。固定轮次时默认连续执行。轮次不会重叠，到时完成当前轮再退出。报告默认写入 `dist/eval-soak.json`，每轮更新。运行时为 `running`，以最终的 `passed` 或 `failed` 为准。
- 每轮先让所有流收到首段输出，保持连接直至所有流都已就绪，再发送 EOF。压测端同时在途的控制请求上限为 64，首输出耗时包含客户端等待。报告的 `worst_round_p95` 是各轮 P95 的最大值。首输出、续租和取消使用工作流评测的绝对预警目标。
- 每轮关闭所有沙箱后，复核临时数据库、Docker 容器、具名卷和控制进程的 Docker 子进程。任何残留都使评测失败。内存和文件描述符跳过前两轮，比较第 3–7 轮与最近 5 轮的中位数。少于 12 轮会标记 `insufficient_samples`。文件描述符增长超过 8 个时失败，RSS 增长超过 32 MiB 时告警。高负载结束后的 RSS 包含尚未归还的内存，与 `make eval` 预热后测量的空载 RSS 分开解读。

### 真实模型评测

`make eval-agent` 仅手动运行，会消耗当前 ChatGPT 账号的 Codex 套餐额度。按[工作流评测](#agent-工作流评测)准备 Docker 和镜像，另需已通过 ChatGPT 登录、能使用 `gpt-6.2-sol` 的 Codex CLI。实测版本为 0.173.0，使用其 app-server 的实验性动态工具接口。普通测试和 CI 只离线检查评分逻辑。

```sh
codex login status
make eval-agent
# 只跑一轮并保留已有报告
KB_ROUNDS=1 KB_REPORT=dist/eval-agent-quick.json make eval-agent
```

默认六个场景各三次，`KB_ROUNDS` 可设为 1–3。每次使用独立的临时 Codex 会话和 Docker 沙箱，核对 ChatGPT 登录方式、模型以及 `high` 推理强度。检测到模型切换即停止。模型收到合成任务和工具返回值，可读写指定项目文件、执行预设命令，在断线场景中还可续读原执行。生成的代码在禁用外网的沙箱内运行。不要用敏感数据替换样例。

| 场景 | 独立验收条件 |
|---|---|
| 代码生成 | 从零创建 Python 包，用额外的输入分别验证导入调用和命令行输出 |
| Bug 修复 | 读源码并复现嵌套区间合并错误，修复后通过原测试和额外边界用例 |
| 多文件重构 | 提取共享计算函数，重挂具名工作区，逐字节核对文件，替换共享函数确认两个调用方均使用它 |
| 测试驱动开发 | 先观察断言失败，再实现分批函数。复测时测试文件必须保持原样，另查空输入、尾批和无效参数 |
| 长任务 | 评测端每 4 秒调用 SDK，把到期时间延到当前时间的 12 秒后。单次执行处理 8 个批次，每批 5 秒，验证跨过启动时的到期点、执行中的续租次数和全部累计值 |
| 异常恢复 | 丢弃已受理的提交响应，再切断首次事件流。核对 SDK 用同一幂等键补发，模型用原执行 ID 和游标续读，并检查订单只落盘一次 |

每次最多 20 次工具调用，Codex 进程限时 240 秒。评分依据是实际操作和独立测试。每次结束后检查数据库、容器和卷，更新 `dist/eval-agent.json`。解读报告时请区分以下情况。

- `agent_failed` 表示模型未完成任务或未通过验收，后续场景继续运行。`model_error` 表示 Codex 调用异常，`sandbox_failed` 表示沙箱操作或资源回收异常，后两项会中止本轮评测。全部计划任务通过时命令才返回成功。
- `seconds` 包含模型等待和沙箱生命周期，`tool_ms` 统计工具调用的端到端耗时，包括程序运行、故障重试和长任务等待。评估沙箱首输出延迟请用 `make eval`。
