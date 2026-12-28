# Antigravity 网关（`antigravity-gateway/`）

把官方的 Antigravity CLI 当作模型后端的网关：**一个 Google 账号一个隔离环境**，对外提供 OpenAI Chat、OpenAI Responses、Anthropic Messages、Gemini 原生四种协议；既可以单独调用，也可以作为 vm2api 的“Gemini 宿主端”，由 vm2api 统一列出、调度和计费。

本目录自成一体，与 vm2api 的其余部分没有文件交集；vm2api 侧的改动只有 `deploy/install.sh`、`docker-compose.yml`、`src/lib/gemini/scheduler.mjs`（两个 `export`）和 `.github/workflows/test.yml`（一个作业），见文末。

## 不做的事

- 不给官方 CLI 打补丁、不加客户端伪装、不做验证绕过或自动注册。运行时就是官方发布的二进制，按官方清单的 SHA-512 校验后安装。
- 一个环境只属于一个账号。换账号只能重建环境，不能在同一个环境里切换登录。
- 每个环境的出口代理由使用者提供；Google 登录由使用者在浏览器里完成。
- 这种用法不符合 Google 的服务条款，账号有被限制的风险；隔离降低关联风险，但不消除。

## 名词

| 词 | 含义 |
|---|---|
| 环境 | 一个 Google 账号的全部：两个系统账号、一份登录数据、一条出口代理、独立的网络命名空间、主机名和 machine-id |
| 环境守护进程 | 每个环境一个（`antigravity-env-<名字>.service`），在环境内拉起并管理官方 CLI 进程 |
| 出口进程 | 每个环境一个（`antigravity-egress-<名字>.service`），在宿主网络里把环境的流量送进出站代理 |
| 网关 | 对外的服务（`antigravity-gateway.service`，只听 `127.0.0.1:8791`），把四种协议的请求交给某个环境 |
| `agw` | 管理命令（`/usr/local/bin/agw`），必须 root |
| 特权助手 | 网关自己不带 root；创建、删除环境，改代理这类事通过一个套接字交给按需拉起的一次性 root 进程（`antigravity-hostadmin.socket`） |
| 宿主适配层 | 网关里应答 vm2api“宿主端命令”的那部分，套接字在 `/var/lib/antigravity-gateway/vm2api/control.sock` |

## 主机要求

- Linux，systemd 247 或更新（单元里用到 `ProcSubset=`、`ProtectClock=`、`PrivateNetwork=`、`IPAddressDeny=` 等；只在 255 上验证过），内核支持用户命名空间。
- `/usr/bin/python3`（3.8 以上，只用标准库）、`curl`、`tar`。不需要 pip 包，不需要 Node。
- 环境的出口代理：HTTP CONNECT 或 SOCKS5，带或不带认证，形如 `http://用户:密码@主机:端口`、`socks5h://…`。代理地址只写入 `/etc/antigravity-gateway/envs/<名字>.proxy`（0440，所属组可读），不出现在任何日志里。

## 安装

在仓库的检出处执行；`<目标>` 是 `ssh` 认得的任意写法（主机名或 `~/.ssh/config` 里的别名）：

```sh
antigravity-gateway/deploy.sh <目标>        # 传送程序文件并在目标机上以 root 安装到 /opt/antigravity-gateway
ssh <目标> agw install                      # 目录、网关账号、agw、systemd 单元、特权助手套接字
ssh <目标> agw runtime install              # 下载官方 CLI，校验后安装
ssh <目标> agw gateway init                 # 生成配置和 API Key，启动网关
```

已经在目标机上时，直接运行本目录的 `install.sh` 即可，效果相同。重复执行是安全的；被替换的旧程序文件留在 `/opt/.antigravity-gateway.previous`。安装和升级都不会重启任何服务，改完程序后用 `agw gateway restart` 和 `agw env restart <名字>` 生效。

## 用法

```sh
printf '%s\n' 'socks5h://用户:密码@主机:端口' | agw env create acc1   # 建环境并绑定出口
agw env login acc1                          # 打印官方登录链接；在浏览器里完成 Google 登录
agw env status acc1 --auth                  # 是否已登录、守护进程是否可达
agw gateway key                             # 网关的 API Key（只在该文件里，不要贴进工单或聊天）
```

直连网关时，四种协议都指向 `http://127.0.0.1:8791`：`/v1/chat/completions`、`/v1/responses`、`/v1/messages`、`/v1beta/models/<模型>:generateContent|streamGenerateContent`，鉴权用 `Authorization: Bearer <Key>`（也接受 `x-api-key`、`x-goog-api-key`）。模型名用 CLI 自己的名字，例如 `gemini-4-neon`、`claude-sonnet-5-5`，可以带档位后缀 `gemini-4-neon-high`；`gateway.json` 的 `models` 里可以配别名。

| 命令 | 作用 |
|---|---|
| `agw env list` / `status <名字> [--auth]` / `probe <名字>` | 环境，登录状态，环境里能看到的网络 |
| `agw env models <名字>` / `run <名字> --text …` | CLI 提供的模型与档位；发一条提示词做诊断 |
| `agw env proxy <名字>` | 换出口代理（从标准输入或隐藏提示读入），保留登录 |
| `agw env enable` / `disable` / `restart` / `remove <名字>` | 启停、重启、删除（删除即清除登录与代理绑定） |
| `agw runtime info` / `verify [--full]` / `install [--version X]` | 官方 CLI 的版本、校验、安装 |
| `agw gateway status` / `start` / `stop` / `restart` / `key` | 网关服务 |

## 接入 vm2api（推荐）

vm2api 不直接管 Gemini 环境，而是通过本机套接字向一个“宿主端”下命令。让网关来当这个宿主端，vm2api 的面板就能像管它自带的 Gemini 环境一样管网关的环境：列出、创建、在面板里完成 Google 登录、绑定 vm2api 代理页里的代理、启停、并发与权重、用量日志和调度。客户端只需要 vm2api 的一把 Key，`/v1/messages`、`/v1/chat/completions`、`/v1/responses`、`/v1beta` 四种入站都能用。

1. 按上面装好网关（环境可以之后在面板里建）。
2. 在 vm2api 安装目录的 `.env` 里加两行，再重建控制面容器：

   ```sh
   VM2API_GEMINI_HOST=gateway
   VM2API_GEMINI_SOCKET_DIR=/var/lib/antigravity-gateway/vm2api
   ```

   `docker-compose.yml` 把这个目录只读挂载到容器里控制面找套接字的位置。vm2api 的安装器看到 `VM2API_GEMINI_HOST=gateway`，会停用自带的 `vm2api-gemini.service`、`vm2api-gemini-maintenance.service`，并给它们各加一条拒绝启动的 drop-in（单元文件原样保留；它们管理的是另一套需要付费席位的运行时，数据留在 `/var/lib/vm2api-gemini/`）。要切回去：删掉 `.env` 里这两行，重建控制面容器，执行 `install.sh prepare-gemini`，它会移除这两条 drop-in。

**如果用的是上游的安装器或面板里的升级按钮**：`docker-compose.yml` 每次都会被换成上游模板，上面那行挂载设置随之丢失。把挂载直接写进不会被替换的 `docker-compose.override.yml` 就不怕：在 `services.vm2api.volumes` 下加一行 `- /var/lib/antigravity-gateway/vm2api:/run/vm2api-gemini:ro`（容器内路径相同的挂载会覆盖主文件里的那一条）。
3. 在 vm2api 的代理页登记环境的出口代理，再认领已经建好的环境：`agw vm2api adopt <名字> --proxy-id <vm2api 里的代理编号>`。以后新建的环境直接在面板里建，不需要这一步。

模型名在面板里按 vm2api 的约定显示：Google 的保持原名（`gemini-4-neon`），Claude 加 `anti-` 前缀（`anti-claude-sonnet-5-5`），其余第三方加 `ag-` 前缀（`ag-gpt-oss-120b`）。

宿主适配层随网关一起启动；`/etc/antigravity-gateway/gateway.json` 里写 `"vm2api": false` 可以关掉它。

两点如实说明：

- vm2api 创建环境时会生成一套机器身份并要求宿主端回执，没有开关。网关收下并回执，但**不应用**；环境用的是自己生成的主机名和 machine-id。面板“机器身份”页显示的因此与实际不符。
- 面板的“Gemini 维护”页管的是自带的那套运行时，这里显示不可用是正常的。

**额度**：面板里的剩余额度来自官方 CLI 自己的 `agy usage --json`，照 T3 Code 的做法跟着使用情况读、不按钟点读。网关启动后每个环境读一次；此后环境上有回合结束，至多每 `usage_spacing` 秒（默认 300）读一次；面板刷新过环境、或环境重新登录之后也读；某个回合因额度用尽而失败后立刻读。环境闲置时不读，已知退出的环境不读，有回合进行时不读。自动读取失败时保留上一次读到的结果和它的时间。`gateway.json` 的 `"vm2api"` 里写 `"usage_spacing": 0`，就只在面板手动查询时读；`usage_seconds`（默认 1800）仍是控制面连续两次 `usage-probe` 之间最短间隔。

| 命令 | 作用 |
|---|---|
| `agw vm2api status` | 此刻告诉了 vm2api 哪些环境、什么状态 |
| `agw vm2api adopt <名字> --proxy-id <编号> [--as 面板里的名字]` | 让 vm2api 列出并调度一个 `agw env create` 建的环境 |
| `agw vm2api forget <名字>` | 不再列给 vm2api；环境本身照常可用 |
| `agw vm2api check [--source <vm2api 检出处>] [--dump]` | 核对网关和**已安装的** vm2api 还按同一套约定对话 |

**每次升级 vm2api 之后都要执行 `agw vm2api check`。** 这套宿主端命令是 vm2api 的内部约定，没有文档；它逐项核对命令格式、错误码和五种内部线路的流，对不上会列出差异并以非零退出。控制面容器改名过的话，要把容器名写进 `.env` 的 `VM2API_CONTAINER_NAME`，安装器才找得到它。

## 升级网关自己的程序

`antigravity-gateway/deploy.sh <目标>`，然后 `agw gateway restart`，再对每个环境 `agw env restart <名字>`。官方 CLI 的升级用 `agw runtime install --version X.Y.Z`；升级后重跑下面的检查——CLI 的提示词上限、模型清单都可能变。

## 测试

不需要 root、systemd 或账号，在 Linux 上：

```sh
antigravity-gateway/tests/run_all.sh                 # 四套测试
antigravity-gateway/tests/run_all.sh ../vm2api       # 再加端到端契约，需要 Node 18+ 和已 npm ci 的 vm2api 检出处
```

每个测试逐项打印 `ok` / `FAIL`，有失败则以非零退出。给定 vm2api 检出处时，会用 **vm2api 自己的客户端代码和流读取器**对着测试里的网关跑五种内部线路 × 纯文本 / 工具调用 / 中途失败，结果与 `src/agw/vmcheck.py` 里冻结的期望表比对；vm2api 改了约定，这里会先红。

真机上的检查在 `selftest/`，都以 root 运行，会产生真实的模型调用：

| 脚本 | 内容 |
|---|---|
| `real_check.py` | 经网关的真实代答（多协议、多档位） |
| `stream_check.py` | 四种协议的流式输出，以及调用方中途挂断 |
| `restart_check.py <名字>` | 环境守护进程重启后下一条请求不受影响 |
| `iso_check.sh <环境A> <环境B>` | 两个环境之间、环境与宿主之间的隔离矩阵 |
| `egress_chain_test.sh <一次性环境>` | 出口链路：环境 → 出口进程 → 上游代理，含错误凭据、SOCKS5、非代理目标 |
| `env_probe.py <名字> one\|two\|hangup` | 直接驱动环境守护进程，给工作进程计时 |
| `login_url_check.sh` | 在无网络的临时账号里看一次官方登录链接的形状 |
| `vm2api_explain.py <模型> <Key编号\|-> <协议>` / `vm2api_usage.py [条数]` | 问 vm2api 为什么选或不选某个环境；它记录了哪些请求 |
| `secrets_scan.py [行数]` | 网关、特权助手和各环境的日志里有没有出现 Key、代理地址或密码（只打印标签和次数） |

## 已知限制

- 官方 CLI 在每个回合的结果里报告该回合的 token 数（输入、输出、思考、缓存读取），网关用它作为用量。拿不到时退而求其次：CLI 在回合结束时说上下文窗口有多满（含它自己约 9,000 token 的开场内容），总数减去回答的估算值当作提示 token，回答 token 按文本估算——这种数字只能当参考。
- **额度查询（面板里看到的剩余额度）**靠官方 CLI 的配额命令 `agy usage --json`（1.5.22 起才有，T3 Code 跑的也是它；更早的版本退回 `-p /usage` 打印模式）。它不接受指定配置目录的参数，总是把状态放在 `antigravity-cli` 里，而环境的登录是在 ACP 模式下做的、存放在另一个目录里。环境守护进程启动时把这两个目录用一个符号链接连起来，官方命令才看得到登录。每查一次，CLI 会在环境资料里留下自己这次运行的东西（2026-12-12 在 1.5.28 上实测三次 `agy usage --json`，分别留下 1、1、3 项：运行日志，有时还有它这次运行的会话记录），守护进程随后删掉；所以查询只在没有回合进行时做，读的时机见“接入 vm2api”一节。
- ACP 握手里，网关把客户端报成 T3 Code（`t3-code` / `T3 Code` / `0.1.15`，版本号随 T3 Code 的发布手工更新），并像 T3 Code 那样声明接收 `session.notices` 和 `session.compaction`：agent 因此可能发来会话通知和上下文压缩更新，它们不进入回答，通知的标题会记在该回合的日志行里。
- 官方 CLI 1.5.28 的单次 `session/prompt` 用户输入上限为 191,588 字节（按整条提示合计，拆成多块不放宽，超限会被悄悄截尾），但 `session/new` 的 `_meta.antigravity.systemPrompt.append` 不受此 191 KB 截尾限制（2026-12-11 实测 1.49 MB / 535K token 无截断）。网关现采用混合架构：
  - 系统提示词、`<tools>` 定义、冷启动历史以及任何超过 `prompt_limit`（默认 191,588 字节）的单条大消息/大工具输出自动经 `_meta.antigravity.systemPrompt.append` 承载，保证单次 `session/prompt` 永远不超过 `prompt_limit`；整段对话总上限改由 `context_limit`（默认 4 MiB）约束（不支持 `systemPrompt.append` 的 agent 仍按 `prompt_limit` 拒绝）。
  - 同一对话的增量多轮追问（按 `prompt_cache_key` 或 `配置 + 首条消息` 识别）直接复用已打开的 ACP 会话，仅发送新增 delta 消息（每 worker 最多保留 16 个空闲会话、空闲 24 小时回收，与 Gemini 隐式前缀缓存最长 24 小时的尽力而为保留窗口对齐），保持同一 `Conversation ID` 从而命中 Google 隐式前缀缓存（实测同档位多轮达 91%–97%）；中途切换思考档位不新建会话，历史编辑/压缩/工具或模型变更/worker 重启会自动关闭旧会话或透明冷启动回退，无脏状态泄漏。
  - `session/new` 默认附带 `_meta.disable_built_in_tools: true`（不支持时自动回退）。升级官方 CLI 后须重测 `session/prompt` 截尾阈值与 `systemPrompt.append` 行为。
- **环境资料目录留存**：每个新建 ACP 会话都会在环境的 `.gemini/antigravity-acp/` 下留下 `conversations/`、`brain/`、`annotations/` 及 `log/` 记录；环境守护进程每 10 分钟清理一次超过 48 小时且不再活跃的会话记录、崩溃日志和已退出 worker 的日志，不触碰登录凭据、全局索引文件或仍在内存复用的会话。可通过环境单元的 `AGW_PROFILE_RETENTION_HOURS` 调整保留时长（默认 `48`，设为 `0` 关闭清理）。
- `/v1/responses` 按 Codex 这类客户端的实际用法来读：自定义工具（客户端给出的语法会写进工具说明，这里的模型不像 OpenAI 的那样边写边受语法约束）、命名空间里的工具（含客户端侧独立联网搜索工具如 `web.run`）、内置的本地 shell 等工具，以及工具调用与结果、`agent_message`、`compaction`、中途的 developer 消息等输入项。两点局限：服务端托管的 `web_search`、`image_generation` 工具被忽略（网关本身不代搜，客户端侧声明的工具可正常调用）；思考摘要（`reasoning` 输出项）不返回。
- 模型偶尔不写 `<tool_calls>` 块，而是把调用方声明的某个工具（如 Codex CLI 的 `exec_command`）当成自己的函数调用直接发出来；官方 CLI 对不认识的工具只报错、不执行（2026-12-19/20 见于长时间空闲后的头几批请求）。网关把这种调用原样转成对该工具的调用交给调用方，并停掉该回合：按通知里的 `name`（没有时按标题 `Run <工具名>`）认出它是调用方声明过的工具，取 `rawInput`/`args` 作参数，等 agent 判为未知工具（`failed` 或“unknown tool”）后转交；agent 3 秒内不判也同样转交，不让请求挂到超时（官方 agent 的首条通知对未知工具也说 `in_progress`，不能据此判断它真的在执行）。名字不是调用方工具的原生调用（2026-12-20 见到一次 `manage_task`）、或同名工具真的执行完，仍按 `agent_tool_use` 取消，日志记下通知的字段。
- 多账号池化（多个环境同时被调度）在真实账号上尚未验证过。
- 一次提示的取消约需 1 秒生效。
