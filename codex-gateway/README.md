# codex-gateway

Isolated per-account host gateway for ChatGPT / Codex driven by the **official, unpatched `@openai/codex` CLI** (`codex app-server --stdio`).

Mirrors `antigravity-gateway/` symmetrically with completely disjoint paths, UIDs (`30100`, `32000–32999`), systemd units, and ports (`127.0.0.1:8792`), so both gateways run cleanly side by side on the same host.

## Architecture

- **One ChatGPT/Codex account per isolated Linux environment** (`cgw-<name>`, UID `32000–32999`), running inside `PrivateNetwork=yes`, private UTS hostname, private `/etc/machine-id`, and zero Linux capabilities.
- **Separate egress helper** (`cgwe-<name>`) holding the proxy URL (`0600` under `/etc/codex-gateway/proxies/`), answering `egress.sock` only for `cgw-<name>` (`SO_PEERCRED`). The official `codex` binary connects only to its loopback relay (`127.0.0.1:18080` HTTP CONNECT / `127.0.0.1:18081` SOCKS5) and never sees proxy credentials or direct internet routes.
- **Official unpatched runtime**: `cgw runtime install` downloads `@openai/codex` Linux x64/arm64 directly from npm, verifies SHA-512 `dist.integrity`, extracts the ELF binary read-only (`0555`, `root:root`), and re-verifies SHA-256 on every environment start.
- **Stateful thread & dynamic tool-call reuse**: drives `codex app-server` over JSON-RPC 2.0 (`experimentalApi: true`) with built-in tools disabled, dynamic client tools via `dynamicTools`, parked `item/tool/call` resumption for native multi-turn tool loops, and `thread/inject_items` (with fallback) for cold starts.
- **Client tools only, called directly**: the account catalog the backend serves declares `tool_mode=code_mode_only` for every model, which outranks the `features.code_mode*` flags: the official CLI then registers its own code-mode `exec` ahead of client tools and evaluates the model's `exec` call inside the sandbox instead of forwarding it (for a real Codex CLI client that can never work: the nested tools its `exec` advertises exist only on the client machine). Other catalog fields add built-in collaboration, `apply_patch`, clock and user-messaging tools. `envd` therefore derives a static catalog (`model_catalog_json`, passed to each worker with `-c`) from the account catalog the official CLI caches in `models_cache.json`, with those fields removed, and keeps it fresh with a short-lived app-server started without the override. `cgw env status` shows the result as `model_catalog`; without one (not signed in, backend unreachable and no earlier catalog) the official catalog stays in use.
- **Built-in shell pinned off by managed requirements**: the official CLI re-enables `unified_exec` whatever `features.unified_exec` says unless a requirements layer pins it. `/etc/codex-gateway/requirements.toml` is bind-mounted read-only at `/etc/codex/requirements.toml` in every environment; `envd` refuses to start without that pin, and `cgw env restart <name>` re-renders stale units from the current template before restarting.
- **Zero-patch vm2api integration (Codex ABI 2)**: exposes `/var/lib/codex-gateway/vm2api/codex-shared-kernel.sock` implementing `vm2api`'s full ABI 2 shared-kernel protocol (`GET /internal/health`, `GET /internal/v1/describe`, accounts `reconcile`/`PUT`/`DELETE`/`health`, `PUT /credential`, `ops/refresh`, `ops/usage`, `ops/models`, `ops/reset_credits`, `ops/consume_credit`, `POST /internal/v1/codex/responses`, `/interrupt`, `/cancel`). Set `VM2API_CODEX_HOST=gateway` and `VM2API_CODEX_SOCKET_DIR=/var/lib/codex-gateway/vm2api` in `/opt/vm2api/.env` so unmodified `vm2api` containers automatically adopt `codex-gateway` without spawning `kin-codex-kernel`.

## Quick Start (Linux host, root)

```bash
# 1. Install program files & base systemd units
codex-gateway/install.sh

# 2. Download & verify official @openai/codex runtime
cgw runtime install
cgw runtime verify --full

# 3. Initialize & start front gateway (127.0.0.1:8792 + vm2api ABI 2 socket)
cgw gateway init
cgw gateway status

# 4. Verify vm2api integration (after mounting /var/lib/codex-gateway/vm2api -> /opt/vm2api/vms/run)
cgw vm2api check
cgw vm2api status

# 5. After another official runtime or a change to the model catalog handling: prove that tool
#    calls reach the client (two small model turns on a signed-in environment). The tool defaults
#    to `exec`, the Codex CLI's main tool; pass another name to cover plain API clients.
python3 -I /opt/codex-gateway/selftest/tool_loop.py <env> [model] [tool]
```

## Standalone Environment Management

```bash
printf 'socks5h://user:pass@proxy-host:1080\n' | cgw env create gpt1
cgw env probe gpt1
cgw env login gpt1            # interactive ChatGPT device-code login inside the sandbox
cgw env status gpt1 --auth
cgw env models gpt1
cgw env quota gpt1
cgw env run gpt1 --model gpt-5.4 --text "Say hello."
```
