# Codex 网关（vm2api 的官方 CLI 驱动 GPT/Codex 宿主端）

`codex-gateway/` 是本仓库中与 `antigravity-gateway/` 对称的独立组件：把官方的 `@openai/codex` CLI（原版不打补丁，`codex app-server --stdio`）作为 GPT/Codex 模型后端，一个 ChatGPT/Codex 账号一个隔离 Linux 环境（独立 UID、独立 `PrivateNetwork` 网络命名空间、独立主机名 / `machine-id`、独立出口代理进程）。

除了作为独立网关监听 `127.0.0.1:8792`（提供 OpenAI Responses / OpenAI Chat / Anthropic Messages 接口），它还完整实现了 vm2api 的 **Codex ABI 2 共享内核协议**（`codex-shared-kernel.sock`），无需修改或重编 vm2api 容器镜像即可无缝接管面板上的 GPT 槽位。

| | 容器内置 `kin-codex-kernel` | Codex 网关（`codex-gateway/`） |
|---|---|---|
| 驱动方式 | Rust 直连 `chatgpt.com/backend-api/codex/responses` HTTP/WS | 官方原版 `@openai/codex` CLI（`codex app-server --stdio`） |
| 隔离形态 | 共享容器进程内按账号配置代理 | 一账号一隔离环境（独立 UID `32000–32999`、`PrivateNetwork=yes`、独立出口服务 `cgwe-*`、零 Linux Capabilities） |
| 凭证存储 | 容器目录 `vms/<id>/codex-credentials.json` | 隔离环境 `$CODEX_HOME/auth.json`（`0600` 归属环境 UID，网关与出口进程均不可读） |
| 多轮/工具调用 | 每次发完整上下文或 WS 续接 | 官方 CLI 线程复用 + 动态工具调用（`dynamicTools` / `item/tool/call` 挂起续跑） + `thread/inject_items` |
| 入口 | vm2api 面板 | vm2api 面板（ABI 2 共享内核接管），或独立 `127.0.0.1:8792` |

安装、命令与运维说明见 [codex-gateway/README.md](../codex-gateway/README.md)。

## 启用

在 vm2api 安装目录的 `.env` 中加入：

```sh
VM2API_CODEX_HOST=gateway
VM2API_CODEX_SOCKET_DIR=/var/lib/codex-gateway/vm2api
```

若使用上游官方安装器或面板升级（可能覆盖 `docker-compose.yml`），建议同时在 `docker-compose.override.yml` 的 `services.vm2api.volumes` 中保留：

```yaml
- /var/lib/codex-gateway/vm2api:/opt/vm2api/vms/run
```

（注意：**不要**加 `:ro`，因为 vm2api 的 `writeSharedKernelConfig` 会检查并同步 `codex-shared-kernel.json`。）

然后重建控制面容器，并执行 `deploy/install.sh prepare-codex` 或 `cgw vm2api check`。如需切回容器内置 `kin-codex-kernel`，删掉 `.env` 中两行与 override 挂载并重建容器即可。

## vm2api 这一侧改了什么

| 文件 | 改动 |
|---|---|
| `docker-compose.yml` | 将容器 `/opt/vm2api/vms/run` 挂载参数化为 `${VM2API_CODEX_SOCKET_DIR:-./vms/run}`（未设置时默认行为不变） |
| `deploy/install.sh` | 新增 `VM2API_CODEX_HOST=gateway` 分支、`prepare-codex` 子命令，并在 `install`/`upgrade` 时清理旧 `.bin` 印记并执行 `cgw vm2api check` |
| `codex-gateway/` | 网关本体、ABI 2 契约探针、测试套件与真机自检 |

## 升级 vm2api 之后

每次升级 vm2api 控制面镜像后，执行 `cgw vm2api check` 验证容器内可见 `/opt/vm2api/vms/run/codex-shared-kernel.sock` 且 ABI 2 客户端契约未发生变化。
