# Agent 会话与恢复

以下接口需要从同一份源码构建控制服务、Linux Runner 和 SDK。安装脚本和下载链接仍指向 v0.1.0，该版本只提供基础接口。升级前备份数据库并停止旧控制服务。旧沙箱可以继续使用基础调用，使用新特性时请新建沙箱。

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
| 接管已有沙箱 | `Sandbox.connect(box_id)` | `await Sandbox.connect(boxId)` |
| 续租至至少从现在起 600 秒 | `box.renew(600)` | `await box.renew(600)` |
| 查询状态与执行余额 | `box.info()`、`box.budget()` | `await box.info()`、`await box.budget()` |
| 取回任务 | `job = box.execution(run_id)` | `const job = box.execution(runId)` |
| 从游标后续读 | `job.events(after=seq)` | `job.events(seq)` |
| 请求取消并确认结果 | `job.cancel()`、`job.wait()` | `await job.cancel()`、`await job.wait()` |
| 交互终端 | `box.start(["sh"], pty=True)` | `await box.start(['sh'], { pty: true })` |
| 调整行列 | `job.resize(36, 96)` | `await job.resize(36, 96)` |
| 暂停与恢复 | `box.pause()`、`box.resume()` | `await box.pause()`、`await box.resume()` |

- 创建和启动命令在连接出错时最多用原键补发一次。事件流默认按最后收到的事件 ID 重连两次。仍无法确认时，`StreamError` 携带执行 ID 和游标，Python 字段为 `execution_id`、`last_event_id`，TypeScript 为 `executionId`、`lastEventId`。用原 ID 核实状态，避免重复运行有副作用的命令。
- Runner 对每次执行保留最近 256 KiB 或 256 个事件。运行中的命令与最近完成的 16 个命令保留回放缓冲，较早命令保留摘要和结果。输出淘汰产生 `gap`。SDK 的 `wait` 和 `run` 默认合计收集最多 1 MiB 可用输出，可用 `max_output_bytes`、`maxOutputBytes` 调整。截断、历史输出缺失或只能取回终态时会标记截断。需要完整大文件时把产物写入工作区。沙箱关闭后只保留执行元数据。
- `stdin` 可提供初始字符串或字节，默认写完关闭。加 `interactive` 后用 `write` 继续写入，最后发送 EOF。初始输入及每次写入各限 32 KiB，JSON 整体限 64 KiB。每个任务最多排队 8 次写入，204 表示入队，输入请求不自动重试。PTY 默认 24 行 80 列，标准错误合并到标准输出，EOF 发送 Ctrl-D。
- `cwd` 必须为工作区内已有的相对目录。`env` 只影响这次执行的进程。控制服务不保存命令、输入和临时环境变量正文。避免向沙箱注入长期凭据。
- `Paused` 暂停 Runner 管理的命令进程组。租期、命令超时和配额占用继续，仍可查询、续读、取消、续租、销毁。暂停期间禁止新命令、新文件操作和新端口代理连接。已有连接和脱离进程组的进程不受暂停保证。配置常驻服务的沙箱不支持暂停。暂停与恢复需要当前版本，控制服务先提交期望状态，再签名通知 Runner。收到 503 后应重新查询状态并重试目标操作。

## 工作区、文件快照和预热

- 创建时用 `workspace` 指定已授权的持久工作区名称。沙箱终止后可用 `box.release_workspace()` 或 `await box.releaseWorkspace()` 释放，SDK 从原沙箱记录读取工作区身份，使用 If-Match。即使调用进程退出，控制服务也会定期继续已受理的删除。工作区一旦删除，数据不可恢复。
- `list_files` / `listFiles`、`remove_file` / `removeFile` 用于列表和删除。目录上传使用 `upload_dir(local, path)` / `uploadDir(local, path)`，下载使用 `download_dir(local, path)` / `downloadDir(local, path)`。下载目标目录须不存在。上传逐个文件写入，失败时先前的成功写入会保留。
- `snapshot(path)` 把普通文件读入 SDK 进程内的字节映射。`restore(files, path)` 逐文件覆盖，保留其他文件。`clone()` 以相同规格名称创建新沙箱并恢复文件。请在写入停止后调用。快照最多 64 MiB、1000 个条目，拒绝符号链接和特殊文件。文件快照不保留空目录、权限、时间戳、运行中的进程和内存。需要跨任务直接复用完整文件系统时选保留工作区。
- Python 使用 `with SandboxPool(2) as pool`。TypeScript 先创建 `const pool = new SandboxPool(2)`，在 `try` 中执行 `await pool.fill()`，在 `finally` 中执行 `await pool.close()`，这样即使预热中途失败也能回收已创建的沙箱。预热池按当前租户、单一规格创建 1–16 个一次性沙箱。取出时调用 `take()`，用后由调用方关闭，手动 `fill()` 补充，空池按需新建。预热实例会占用配额并消耗租期，池关闭只清理未取出的沙箱。建议由一个调度者串行管理池。

## 配置与验证

| 位置 | 配置与行为 |
|---|---|
| Profile 的 `execution_limit` | 每个沙箱可接受 1–4096 个不同执行 ID，默认 128，续租不重置。并发上限为 8。`rejected` 的 `reason` 区分 `execution_limit` 与 `concurrency_limit`。临时并发拒绝后用新键重新申请，已拒绝的键始终返回原结果 |
| 顶层 `history_retention_days` | 默认 0，永久保留。设为 1–36500 后，从确认终止开始计时，每分钟最多清理 100 个沙箱及相关执行、幂等键和审计。迁移旧终态记录从升级时开始计时。清理后重用旧键会创建新任务。先按需导出审计数据。活跃实例和保留工作区独立管理 |

### Docker 受控出网

仅在单机可信模式启用。运行 `./deploy/proxy.sh kb-packages`，把它打印的两个字段合并到目标 Profile。脚本需要支持隔离网关和多网络容器的 Docker Engine。默认策略见 [squid.conf](../deploy/squid.conf)，只放行到指定包仓库域名的 CONNECT 443。第二个脚本参数可以指定自有 Squid 配置的绝对路径。代理使用单独的外网桥，沙箱只接入 IPv4 内部隔离网桥。网桥不符合要求时拒绝启动。

```json
{"network": "kb-packages", "https_proxy": "http://kb-packages-proxy:3128"}
```

同网桥成员可以互访，按信任域分别部署网络和代理。代理校验 CONNECT 目标，不解密 TLS，不审核路径与包内容。私有解析或合成 DNS 地址可能被拒绝。Hosted 禁用出网，Kubernetes 继续使用独立的 [NetworkPolicy](kubernetes.md)。所有关联沙箱终止后按脚本输出停止代理并删除两张网桥。

### 自动化验证

- `make test` 运行静态检查与竞态测试。`make test-docker` 和 `make test-sdk` 使用默认 Python 镜像，后者自动建立临时控制服务和数据库，验证幂等、断流恢复、交互和文件操作。
- `make test-egress` 用临时内部网络和本地回显服务验证代理允许与拒绝规则。它需要可用的测试网段 192.0.2.0/24 和已固定摘要的 Squid 镜像。
- `make bench` 测试数据库幂等重试，并在已缓存镜像上运行并发 Docker 任务。用 `KB_CONCURRENCY=4 KB_ROUNDS=3 KB_COMMANDS=160 make bench` 测试长会话。报告包含 SDK 创建与回收时间、首个 stdout 事件、上传期间的续租和取消、容器 cgroup v2 内存、控制服务 RSS。容器内存采样包含采样命令自身，控制服务 RSS 不含宿主 Docker CLI。命令数量最多 4093，另有两次采样和一次取消任务。失败时命令返回非零退出码。增大并发前应检查宿主容量。
