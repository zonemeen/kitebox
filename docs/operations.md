# v1.1.0 升级、回退和验收

这里的版本号指当前源码和本地构建产物。远端可下载的版本以 [GitHub Releases](https://github.com/zonemeen/kitebox/releases) 为准。`make release` 只生成本地文件。

## 单机安装和升级

准备 Go 1.26、Docker、Make、uv、Node.js 22.13+ 和项目固定的 pnpm 11.9.0。安装脚本使用 curl、jq、OpenSSL 和 tar，升级已有 SQLite 数据库还需要 sqlite3。

1. 升级前停止接收新任务。保存沙箱与执行 ID、游标和幂等键。能排空的任务先排空。停止旧控制服务，单独备份需要保留的卷和配置。数据库备份不包含工作区文件。运行中的 Runner 仍会按上次确认的租约退出。
2. 在仓库根目录构建并校验。脚本会在替换前备份现有数据库、程序和配置到 `~/.kitebox/backup.*` 并检查 SQLite 完整性，保留令牌。升级自定义服务时单独管理程序、配置和状态路径。不要覆盖正在使用的 Runner 文件，使用新的文件或新版本的只读挂载。

```sh
make release
dist="$PWD/dist/v1.1.0"
(cd "$dist" && shasum -a 256 -c SHA256SUMS)
KITEBOX_RELEASE_DIR="$dist" ./install.sh
export KITEBOX_TOKEN="$(cat "$HOME/.kitebox/token")"
"$HOME/.kitebox/bin/kiteboxd" --version
curl -fsS http://127.0.0.1:8090/readyz
curl -fsS -H "Authorization: Bearer $KITEBOX_TOKEN" http://127.0.0.1:8090/v1/workspaces
```

3. 在应用环境中安装需要的客户端，例如 `uv pip install "$dist/kitebox-1.1.0-py3-none-any.whl"` 或 `pnpm add "$dist/kitebox-sdk-1.1.0.tgz"`。用测试租户创建、执行、读写、取消并确认回收，核对旧任务状态和工作区，再开放写入。首次启动会自动迁移数据库。历史和工作区的自动清理默认均关闭。
4. 后续直接运行 `./install.sh` 会使用已安装的程序。指定本地目录或已发布标签 `KITEBOX_VERSION=vX.Y.Z` 才会主动替换。只从可信来源取得压缩包和摘要。SHA-256 可检测文件损坏，不能独立证明发布者身份。

**回退窗口**在重新开放写入前。停掉新控制服务，保留当前目录作为故障现场，在干净目录中从同一个备份恢复 `bin/`、`kitebox.json`、`state.db`，保留原令牌和运行路径。不要混用新库的 `-wal`、`-shm` 文件。检查 `sqlite3 state.db 'PRAGMA integrity_check'` 返回 `ok`，再启动旧版。已经接受新写入、续租或删除后，先核对真实容器和工作区，避免旧库丢失新任务或重新授予写入权。此时优先前向修复。

## 集群

停止写入并停掉全部旧控制副本。备份 PostgreSQL 和 PVC，保留原 `KITEBOX_CLUSTER_KEY`。在独立数据库验证恢复，示例使用 libpq 的连接服务名以免把口令写入命令行。

```sh
umask 077
pg_dump -Fc -f kitebox.dump "service=kitebox"
pg_restore --exit-on-error -d "service=kitebox_restore" kitebox.dump
```

恢复目标应是新建的空库。使用新的 Runner 镜像或版本化只读 PVC，先启动一个新控制副本，检查迁移、证书、租户配额、工作区和在途任务，再启动同版本的其他副本。回退时停掉新副本，将旧版连接到已验证的恢复库。保留原数据库，避免新旧控制器同时管理相同实例。

## 接口和日常检查

- 现有 `/v1` 操作、幂等语义和必填字段保持兼容。客户端应忽略未知响应字段，遇到未知状态时先查询，避免推断执行成功。新增 `Paused` 表示可续租和管理已有任务，恢复后才能提交新命令。旧 Runner 不支持的执行选项返回 409。
- `/healthz` 检查进程，`/readyz` 检查数据库。两者均公开，不能证明运行时能够创建沙箱。带认证的 `/metrics` 返回控制服务请求计数和当前租户的实例、服务指标。关注持续的 5xx、`Unavailable`、`Terminating` 和长期 `deleting` 的卷，结合日志中的沙箱 ID 排查。
- 遇到 `unknown` 先核对任务副作用。遇到 `gap` 从工作区取完整文件。缩短保留期前先导出审计并备份空闲卷。工作区删除需核对原始 `workspace_id`，收到 412 后停止重试。

## 验收记录

### v1.0.1 和 v1.1.0 工作流评测

v1.0.1 增加工作流评测和性能对比，v1.1.0 增加长稳和并发评测。两个版本沿用 v1.0.0 的 HTTP 契约、数据格式和部署依赖。评测使用单独的临时数据库。命令和报告字段见[评测说明](agent-sessions.md#agent-工作流评测)。

在 ARM64 macOS、Docker Desktop 29.7.2、10 vCPU 和 7.75 GiB Docker 虚拟机上，用同一份 v1.1.0 评测脚本分别运行两版程序。两版各通过 9 项检查。下表使用 10 个沙箱、每箱 3 条流和 8 MiB 文件，共 5 轮，另做 100 次内存对照和到期回收检查。

| 指标 | v1.0.1 基线 | v1.1.0 |
|---|---:|---:|
| 首输出 P95，750 条命令 | 26.17 ms | 25.69 ms |
| 续租 P95，50 次 | 30.91 ms | 31.37 ms |
| 取消受理 P95，50 次 | 20.44 ms | 19.54 ms |
| 预热后无沙箱时控制进程 RSS | 26.31 MiB | 25.31 MiB |
| Runner 平均增量 | 11.28 MiB | 10.28 MiB |
| 到期回收 P99 | 731.93 ms | 692.84 ms |

不同启动时点会改变整秒到期与下一次扫描之间的等待。初测 v1.1.0 的回收 P99 在 0.81–1.22 s 之间，表中数据使用统一启动时点。默认快速检查仅采 4 组，曾观察到 Runner 增量从 6.29 MiB 上升到 11.71 MiB 的相对告警，100 组对照未复现。容量评审应保留多次报告并比较相同负载。

在同一台机器上用 v1.1.0 跑两组 `make eval-soak`，每组 16 轮，每箱 2 条流、10 条命令、1 MiB 上传和回读。下表按各轮 P95 中的最大值统计，包含客户端排队时间。

| 每轮负载 | 累计沙箱 | 累计命令 | 首输出 | 续租 | 取消受理 |
|---|---:|---:|---:|---:|---:|
| 25 箱、50 条流 | 400 | 4,000 | 71.20 ms | 53.37 ms | 40.24 ms |
| 64 箱、128 条流 | 1,024 | 10,240 | 220.72 ms | 63.07 ms | 38.77 ms |

两组所有命令与回读均通过，每轮回收后无残留容器或卷，控制服务文件描述符均回到 11 个。128 条流触发首输出告警。对首输出要求 100 ms 的场景，可从 50 条流开始在目标节点上复测。共享机器上的峰值会随并行工作负载变化。

另用 `KB_STREAMS=2 make eval-soak` 在同一控制进程上连续运行 6 小时，每 30 秒一轮，每轮 4 个沙箱、8 条同时在线的流。720 轮共创建 2,880 个沙箱，执行 28,800 条短命令，完成 2,880 次 1 MiB 文件上传和逐字节回读。各轮 P95 的最大值为首输出 43.13 ms、续租 71.19 ms、取消受理 68.18 ms。

每轮关闭后，临时数据库中没有活跃沙箱或工作区，Docker 中没有本次残留容器或卷。控制服务没有遗留 Docker CLI 子进程，文件描述符始终为 11 个。回收后 RSS 的中位数从第 3–7 轮的 51.30 MiB 升至最后 5 轮的 65.02 MiB，增长 13.72 MiB，低于 32 MiB 告警线。720 次采样中最高为 80.45 MiB，最后 3 小时的逐小时中位数依次为 75.94、74.72、64.88 MiB。

### v1.0.0 容量与隔离

在 ARM64 macOS、Docker Desktop 29.7.2、10 vCPU 和 7.75 GiB Docker 虚拟机上使用已缓存的示例镜像。控制服务运行在宿主机。以下是本地容量样本，生产节点需要单独复测。

```sh
KB_CONCURRENCY=20 KB_ROUNDS=5 KB_STREAMS=3 KB_COMMANDS=15 KB_UPLOAD_MIB=16 make bench
KB_CONCURRENCY=20 KB_ROUNDS=6 KB_STREAMS=3 KB_COMMANDS=15 KB_UPLOAD_MIB=32 make bench
KB_CONCURRENCY=4 KB_ROUNDS=3 KB_COMMANDS=160 KB_UPLOAD_MIB=8 make bench
```

| 60 条并发流，每箱 16 MiB 文件 | 样本 | P50 | P95 | P99 |
|---|---:|---:|---:|---:|
| 创建受理 | 100 | 10 ms | 80 ms | 88 ms |
| 创建至就绪 | 100 | 1.28 s | 3.91 s | 4.40 s |
| 命令至首次输出 | 1,500 | 40 ms | 76 ms | 102 ms |
| 续租 | 100 | 28 ms | 83 ms | 97 ms |
| 取消受理 | 100 | 15 ms | 37 ms | 44 ms |
| 取消至确认退出 | 100 | 26 ms | 75 ms | 98 ms |
| 上传 | 100 | 775 ms | 1,855 ms | 2,358 ms |

三组均完成，合计 5,220 条短命令、232 次文件上传和逐字节回读，传输并发上限为 8。32 MiB 组首输出、续租、取消受理 P95 分别为 75、84、56 ms。每轮采样未见常驻 Docker CLI 子进程。文件上传期间曾复现探针超时引发的 503，以上数据在限制传输窗口和复核单次探针超时后采集。

补充测量使用相同镜像与资源限制，10 组并行，共 100 对普通休眠容器与已就绪沙箱，通过相同的 `docker exec cat /sys/fs/cgroup/memory.current` 取样。平均增量 11.4 MiB，含采样开销及缓存。租期 9 秒，到期后每 100 ms 查询，确认 `Terminated` 且 Docker 中已无对应容器，P99 为 2.64 秒。另一次单实例预热回收后空载 10 分钟，控制进程 RSS 末次采样 12.3 MiB。

在独立 Linux ARM64 虚拟机上验证了 Docker + runsc、单节点 K3s、PostgreSQL 17、双向 TLS、两个控制实例、服务重启、PVC 重挂、控制器入站和默认拒绝。Docker 出网测试使用本地 Squid 和受控目标。部署前还需对目标节点的真实网络、跨节点调度、存储驱动、运行时和峰值负载执行[集群验收](kubernetes.md#验收范围)。公网包站可用性和生产 SLA 不在本次测量范围内。
