# Antigravity 网关（vm2api 的另一种 Gemini 宿主端）

`antigravity-gateway/` 是本仓库里一个自成一体的组件：把官方的 Antigravity CLI（不打补丁）当作模型后端，一个 Google 账号一个隔离环境，对外提供 OpenAI Chat、OpenAI Responses、Anthropic Messages、Gemini 原生四种协议。除了单独调用，它还能代替[自带的 Gemini 宿主机](gemini-host.md)应答 vm2api 的宿主端命令，这样环境、登录、代理、调度和用量都在面板里统一管理，客户端用一把 Key 就能走四种入站。

| | 自带的宿主（`vm2api-gemini.service`） | Antigravity 网关 |
|---|---|---|
| 运行时 | vm2api 签名的 Gemini 载荷（CRAGGemini） | 官方 CLI 原版，从官方清单下载并校验 |
| 席位 | 面板要求有效的席位 | 不涉及 |
| 入口 | 面板 | 面板，或网关自己的 `127.0.0.1:8791` |
| 环境形态 | vm2api 的槽位 | 一账号一环境：独立的系统账号、网络命名空间、主机名、machine-id 和出口代理 |

安装、命令和限制见 [antigravity-gateway/README.md](../antigravity-gateway/README.md)。

## 启用

vm2api 安装目录的 `.env`：

```sh
VM2API_GEMINI_HOST=gateway
VM2API_GEMINI_SOCKET_DIR=/var/lib/antigravity-gateway/vm2api
```

然后重建控制面容器，并执行 `deploy/install.sh prepare-gemini`：安装器会停用自带的两个宿主服务并给它们各加一条拒绝启动的 drop-in，再运行 `agw vm2api check`。用上游的安装器或面板升级时 `docker-compose.yml` 会被换成上游模板；把挂载写进不会被替换的 `docker-compose.override.yml`（`services.vm2api.volumes` 下加 `- /var/lib/antigravity-gateway/vm2api:/run/vm2api-gemini:ro`）就不怕。把这两行删掉、重建容器、再执行 `prepare-gemini` 即可切回自带的宿主，它的数据一直在 `/var/lib/vm2api-gemini/`。

## vm2api 这一侧改了什么

| 文件 | 改动 |
|---|---|
| `docker-compose.yml` | 宿主端套接字目录在宿主机上的一侧由 `VM2API_GEMINI_SOCKET_DIR` 给出（默认值不变） |
| `deploy/install.sh` | `VM2API_GEMINI_HOST=gateway` 时的宿主准备分支；要操作控制面容器的地方按 `VM2API_CONTAINER_NAME` 找容器 |
| `src/lib/gemini/scheduler.mjs` | 导出 `nativeToolContract` 和 `consumePassthroughStreamResponse` 供契约测试使用，没有行为变化 |
| `antigravity-gateway/` | 网关本体、测试和真机自检 |

## 升级 vm2api 之后

宿主端命令是 vm2api 的内部约定，没有文档。每次升级后执行 `agw vm2api check`，并确认自带的两个宿主服务仍是停用的（`systemctl is-active vm2api-gemini.service vm2api-gemini-maintenance.service` 都应为 `inactive`）。

## 风险

这种用法不符合 Google 的服务条款。网关不伪造状态，也不做验证绕过；隔离降低账号之间的关联风险，但不消除账号被限制的风险。总体说明见 [RISK.md](RISK.md)。
