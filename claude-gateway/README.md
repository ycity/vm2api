# claude-gateway

Isolated per-account host gateway for Claude driven by the **official, unpatched Claude Code CLI** (`claude --input-format stream-json --output-format stream-json --include-partial-messages`).

Mirrors `antigravity-gateway/` and `codex-gateway/` symmetrically with completely disjoint paths, UIDs (`30200`, `33000–33999`), systemd units, and port (`127.0.0.1:8793`), so all three gateways run cleanly side by side on the same host (including native Linux `aarch64` / `x86_64`).

## Architecture

- **One Claude account per isolated Linux environment** (`clgw-<name>`, UID `33000–33999`), running inside `PrivateNetwork=yes`, private UTS hostname (`clgw-<hex>`), private `/etc/machine-id`, and zero Linux capabilities.
- **Separate egress helper** (`clgwe-<name>`) holding the proxy URL (`0600` under `/etc/claude-gateway/proxies/`), answering `egress.sock` only for `clgw-<name>` (`SO_PEERCRED`). The official `claude` binary connects only to its loopback relay (`127.0.0.1:18080` HTTP CONNECT / `127.0.0.1:18081` SOCKS5) and never sees proxy credentials or direct internet routes.
- **Official unpatched native binary**: `clgw runtime install` downloads official Linux `arm64`/`x64` Claude Code releases directly from `https://downloads.claude.ai/claude-code-releases`, verifies exact byte size and SHA-256 against `manifest.json`, locks the binary `0555 root:root`, and re-verifies SHA-256 on every environment start.
- **Zero-text-emulation native tool calls (`can_use_tool` park + in-band SDK MCP)**:
  - Runs official `claude` with `--tools= --strict-mcp-config --setting-sources= --permission-mode=default --permission-prompt-tool=stdio`.
  - Registers an in-band SDK MCP server (`t`) directly over `stream-json` stdio (`initialize.sdkMcpServers` + `control_request: mcp_message`) — no extra HTTP MCP server or sandbox port required.
  - Parks client tool calls on `can_use_tool` (which carries exact `toolUseID` and has no park deadline), returns native `stop_reason: tool_use` to the HTTP caller, and releases parked tools sequentially with < 1 ms in-band `tools/call` responses once the next HTTP turn delivers `tool_result` blocks. Any unexpected built-in tool is denied fail-closed.
- **3-tier Prompt Cache reuse (warm + official `resume` / `forkSession`)**:
  - Tier 1a: Warm parked tool continuation (`can_use_tool` + in-band MCP).
  - Tier 1b: Warm idle session continuation (delta prompt + live `set_model`, `apply_flag_settings`, and `notifications/tools/list_changed`).
  - Tier 2: Persistent `prefix_hash → (session_id, chain_uuid)` cache tree using official `--resume <sid> [--fork-session --resume-session-at <uuid>]` so idle-evicted sessions, retries, edits, and multi-branch forks preserve Anthropic Prompt Cache prefixes and thinking signatures without synthesizing private transcript files.
  - Tier 3: Cold start fallback only for brand-new or foreign histories.
- **Three inbound HTTP protocols** on `127.0.0.1:8793`:
  - Anthropic Messages: `POST /v1/messages` (native `BetaRawMessageStreamEvent` passthrough with `thinking` + `signature` + exact cache usage) & `POST /v1/messages/count_tokens`
  - OpenAI Responses: `POST /v1/responses` (Codex CLI compatible)
  - OpenAI Chat Completions: `POST /v1/chat/completions`
  - Management: `GET /health`, `GET /admin/status` (includes live `rate_limits` 5h/7d snapshots), `GET /v1/models`

## Quick Start (Linux host, root)

```bash
# 1. Install program files & base systemd units
claude-gateway/install.sh

# 2. Download & verify official Claude Code native binary (x64 or arm64)
clgw runtime install
clgw runtime verify --full

# 3. Initialize & start front gateway (127.0.0.1:8793)
clgw gateway init
clgw gateway status
clgw gateway key

# 4. Create an isolated environment (recommended concurrency: 2-4 per Claude account)
printf 'socks5h://user:pass@proxy-host:1080\n' | clgw env create claude-01 --max-workers 3 --timezone America/New_York
clgw env probe claude-01
clgw env login claude-01
clgw env status claude-01 --auth
clgw env run claude-01 --model claude-sonnet-5-5 --text "Say hello."
```
