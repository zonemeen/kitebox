# Kubernetes 部署说明

集群版使用与单机版相同的 HTTP API。控制服务运行在受信命名空间，沙箱运行在独立的工作负载命名空间。控制服务需要通过集群私网访问 Pod 的 8443 端口。

## 运行前提

1. 集群 CNI 必须实际执行 NetworkPolicy。控制服务所在命名空间设置标签 `kitebox.io/control=true`，控制服务 Pod 设置 `app=kiteboxd`。工作负载命名空间只允许受信控制服务管理，禁止其他租户在其中创建资源或网络策略。
2. 将 [隔离策略](../deploy/isolation.yaml) 和 [Role](../deploy/rbac.yaml) 应用到工作负载命名空间。用该命名空间内的 RoleBinding 授权控制服务的 ServiceAccount。控制服务无需读取 Secret 或使用 pods/exec。Secret 写入权限用于实例 TLS 证书，实例删除后由 Kubernetes 依据 ownerReference 清理。
3. 按租户信任等级准备 RuntimeClass、节点进程数上限、存储配额和镜像拉取策略。策略具有叠加语义。必须核对其他策略没有额外放行，并在目标集群实测出网和横向隔离。
4. 执行 `make cluster`。将 `bin/kiteboxd-linux` 作为控制服务入口，将同架构的 `bin/kitebox-runner` 放入受信镜像的 `/kitebox-runner`，也可放在只读、按版本发布的 PVC 根目录，文件名为 `kitebox-runner`。同一个可执行文件可供多个沙箱只读共享。工作负载默认以 UID/GID 65532 启动，不挂载 ServiceAccount Token。
5. 指定独立 PostgreSQL 数据库或 schema，控制面副本共享 `KITEBOX_DB`。首次启动需要建表授权。连接生产库时启用证书验证。所有副本共享强随机的 `KITEBOX_CLUSTER_KEY`，至少 32 字节，只注入控制服务。变更签名密钥前先排空旧会话。

## 配置差异

以 [单机配置](../kitebox.json) 为起点，在顶层配置以下字段。配置中的路径指向控制服务容器内的受信文件。

| 字段 | 用途 |
|---|---|
| `namespace` | 工作负载命名空间。设置后启用 Kubernetes，未编译该适配器时启动失败 |
| `listen`、`cert`、`key` | 例如 `:8090` 及相应服务端证书和私钥路径 |
| `client_ca` | 使用工作负载身份时指定客户端 CA，并在租户中以 `identity` 替换 `token_env` |
| `runner_claim` | 可选。只读执行器 PVC，挂载到 `/kitebox`。省略时使用镜像内执行器 |
| `storage_class` | 启用保留工作区时必填。PVC 使用 ReadWriteOnce，申请规格中的磁盘容量 |

默认工作区使用 emptyDir，CPU、内存和临时存储由资源请求与限制共同约束。Pod 最长运行 24 小时。新沙箱的 Runner 按已确认的短租约退出。控制服务离线期间，已停止的 Pod 对象及工作区占用会保留到控制服务恢复。各节点和控制服务需保持时钟同步。集群运行时不支持相应隔离等级时，不会退回普通容器。

## 按规格启用的能力

- [常驻服务](../README.zh-CN.md#常驻服务与应用就绪)由同一容器中的 Runner 管理。Pod 处于 `Running` 时仍需等待 KiteBox 沙箱进入 `Ready`。无需为每个应用新增 Service、探针容器或 RBAC 权限。

- 保留 `kitebox-isolation` 的默认拒绝规则。`network` 省略或为 `none` 时不设置网络标签。对于 `network: web`，在工作负载命名空间另行应用 [egress.yaml](../deploy/egress.yaml)。按实际 DNS 标签、集群网段和出口要求调整规则。仅允许访问指定模型服务时，可将目标限制为受控出口代理，并在 `env` 中设置无凭据的 `HTTPS_PROXY`。
- `ports` 只控制通过 Runner 访问的回环 HTTP 和 WebSocket 服务。保持 Pod 入站规则仅放行控制服务到 8443。额外只读卷来自工作负载命名空间中预置的 PVC，需确认访问模式、权限和可调度节点。
- 需要 bubblewrap 时，先将 [bwrap.json](../deploy/bwrap.json) 部署到候选节点的 `/var/lib/kubelet/seccomp/deploy/bwrap.json`（使用默认 kubelet 根目录时），再设置 `seccomp_profile: deploy/bwrap.json`。KiteBox 使用 `Localhost` 类型，缺少配置时 Pod 无法启动。控制服务无需写入节点。该文件基于 [Moby 的默认策略](https://github.com/moby/profiles/blob/a0fa70805f742f7da15b367770d802ea2a86c68b/seccomp/default.json)（Apache-2.0），按无额外能力的 Linux amd64/arm64 容器调整，允许创建用户命名空间和 bubblewrap 所需的挂载操作。仍然禁止提权，保留只读根文件系统并丢弃全部 Linux capabilities。

## 验收范围

`make test-cluster` 使用本机 Docker Desktop、kubectl、OpenSSL、Go 和 hostpath 存储类。测试进程通过临时 ServiceAccount 权限访问真实 Kubernetes API，使用两个独立连接池连接临时 PostgreSQL，通过端口转发建立两个控制实例到 Runner 的双向 TLS 连接。测试不需要企业环境或模型密钥。

这项测试覆盖创建、配额、重复申请、续租冲突、Redis 服务就绪与退出后重启、命令执行、回收和同卷重挂。端口转发不经过真实 Pod 间网络策略，需另外验证 CNI。

在专用测试集群上运行 `KITEBOX_TEST_CONTEXT=your-test-context make test-isolation`。测试只使用两个随机命名的新命名空间和四个按摘要固定的 Python Pod。它将 [isolation.yaml](../deploy/isolation.yaml) 应用到测试工作负载，验证控制器能访问 TCP 8443，缺少命名空间标签或 Pod 标签的来源无法访问，沙箱也无法主动连接同级 Pod。结束后删除测试命名空间。执行者需要创建和删除命名空间、管理测试 Pod、应用策略和执行探测命令的权限，无需更改控制服务的 Role。

单节点验收结果及升级步骤见[运维指南](operations.md)。目标集群还需要实测跨节点策略、RuntimeClass、私有镜像仓库、存储故障和容量上限。
