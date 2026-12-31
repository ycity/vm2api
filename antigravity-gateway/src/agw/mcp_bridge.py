"""In-process per-session Streamable HTTP MCP bridge for Antigravity ACP workers.

Runs on loopback (`127.0.0.1:0`) inside `envd`'s isolated network namespace (shared with its
`antigravity acp` child processes; `NO_PROXY=127.0.0.1,localhost`). Each tool-bearing ACP session
gets a unique unguessable `/mcp/<bridge_id>` route advertising the caller's tool catalogue under
sanitized MCP-safe names (`[A-Za-z_][A-Za-z0-9_-]{0,63}`).

Execution is parked upstream on ACP `session/request_permission` before `antigravity acp` invokes
`tools/call`. Once the API caller returns a `tool_result`, `envd` loads that result into this bridge
via `supply_result(...)` and approves `allow_once`; `antigravity acp` then sends `POST /mcp/<id>`
(`tools/call`) and receives the caller's result immediately (<1ms) without ever hitting `mcpcore`'s
call timeout.
"""
import asyncio
import hashlib
import json
import re
import secrets
from collections import OrderedDict, deque

from .common import log

MCP_SERVER_NAME = 'bridge'
# Antigravity ACP 1.6.x prefixes every MCP tool name as `mcp_<server>_<8hex>_<tool>` and rejects
# any combined name not matching `^[a-zA-Z0-9_-]{1,64}$`. Keeping server names <= 7 chars (e.g.
# `b3f9a1c`) leaves 64 - (4 + 7 + 1 + 8 + 1) = 43 chars; capping tool names at 40 chars guarantees
# every registered tool passes ACP validation for any server name up to 10 chars.
MAX_MCP_TOOL_NAME_LEN = 40
MAX_TOMBSTONES = 256
_VALID_MCP_NAME = re.compile(r'^[A-Za-z_][A-Za-z0-9_-]{0,%d}$' % (MAX_MCP_TOOL_NAME_LEN - 1))
_UNSAFE_CHARS = re.compile(r'[^A-Za-z0-9_-]+')


def make_server_name(seed=None):
    """Return a short unique per-session MCP server name (`b` + 6 hex chars = 7 chars).

    Antigravity ACP's `mcp_manager` keys connections by server name per worker process; reusing a
    static name like `"bridge"` across sessions on the same worker causes stale-session 404 drops
    that leave subsequent sessions with zero enabled tools.
    """
    token = re.sub(r'[^a-f0-9]', '', str(seed or '').lower())
    if len(token) < 6:
        token = secrets.token_hex(3)
    return 'b' + token[:6]


def build_tool_name_maps(tools, max_len=MAX_MCP_TOOL_NAME_LEN):
    """Build deterministic bijective `(orig_to_mcp, mcp_to_orig)` maps for a request's tools.

    Antigravity CLI 1.6.x drops/rejects MCP tool names containing `.` or other characters outside
    `[A-Za-z0-9_-]`, and rejects any tool whose prefixed name `mcp_<server>_<8hex>_<tool>` exceeds
    64 characters. Valid names within `max_len` pass through unchanged; others are deterministically
    sanitized/shortened with collision disambiguation.
    """
    limit = max(16, int(max_len))
    valid_re = re.compile(r'^[A-Za-z_][A-Za-z0-9_-]{0,%d}$' % (limit - 1))
    orig_to_mcp = {}
    mcp_to_orig = {}
    for tool in tools or ():
        orig = str(tool.get('name') or '').strip()
        if not orig or orig in orig_to_mcp:
            continue
        if valid_re.match(orig) and orig not in mcp_to_orig:
            safe = orig
        else:
            stem = _UNSAFE_CHARS.sub('_', orig).strip('_') or 'tool'
            if not re.match(r'^[A-Za-z_]', stem):
                stem = 't_' + stem
            if len(stem) > limit:
                h8 = hashlib.sha256(orig.encode('utf-8')).hexdigest()[:8]
                stem = stem[:limit - 9].rstrip('_-') + '_' + h8
            safe = stem[:limit]
            suffix = 2
            while safe in mcp_to_orig:
                tag = '_%d' % suffix
                safe = stem[:limit - len(tag)] + tag
                suffix += 1
        orig_to_mcp[orig] = safe
        mcp_to_orig[safe] = orig
    return orig_to_mcp, mcp_to_orig


def normalize_input_schema(schema):
    if isinstance(schema, dict):
        out = dict(schema)
        if 'type' not in out:
            out['type'] = 'object'
        if out.get('type') == 'object' and 'properties' not in out:
            out['properties'] = {}
        return out
    return {'type': 'object', 'properties': {}}


def parts_to_mcp_content(parts):
    """Convert normalized gateway tool-result parts (`text` / `image`) to MCP `content` blocks."""
    out = []
    for part in parts or ():
        if not isinstance(part, dict):
            continue
        kind = part.get('type')
        if kind == 'text':
            out.append({'type': 'text', 'text': str(part.get('text') or '')})
        elif kind == 'image' and part.get('data'):
            out.append({
                'type': 'image',
                'data': str(part['data']),
                'mimeType': str(part.get('mime') or part.get('mimeType') or 'image/png'),
            })
    if not out:
        out.append({'type': 'text', 'text': ''})
    return out


class SessionBridge:
    def __init__(self, bridge_id, tools, server_name=None):
        self.bridge_id = bridge_id
        self.server_name = str(server_name or '').strip() or make_server_name(bridge_id)
        self.orig_to_mcp, self.mcp_to_orig = build_tool_name_maps(tools)
        self.mcp_tools = []
        seen = set()
        for tool in tools or ():
            orig = str(tool.get('name') or '').strip()
            safe = self.orig_to_mcp.get(orig)
            if not safe or safe in seen:
                continue
            seen.add(safe)
            self.mcp_tools.append({
                'name': safe,
                'description': str(tool.get('description') or ''),
                'inputSchema': normalize_input_schema(tool.get('parameters')),
            })
        self._queued_by_name = {}
        self._queued_any = deque()

    def supply_result(self, mcp_name, content_items, is_error=False):
        payload = {'content': list(content_items or [{'type': 'text', 'text': ''}]), 'isError': bool(is_error)}
        entry = (mcp_name, payload)
        self._queued_by_name.setdefault(mcp_name, deque()).append(entry)
        self._queued_any.append(entry)

    def pop_result(self, mcp_name):
        q = self._queued_by_name.get(mcp_name)
        while q:
            entry = q.popleft()
            try:
                self._queued_any.remove(entry)
            except ValueError:
                pass
            return entry[1]
        while self._queued_any:
            name, payload = self._queued_any.popleft()
            other = self._queued_by_name.get(name)
            if other:
                try:
                    other.remove((name, payload))
                except ValueError:
                    pass
            return payload
        return {'content': [{'type': 'text', 'text': 'No pending tool result available for %s' % mcp_name}], 'isError': True}


class McpBridgeServer:
    """Async loopback HTTP/1.1 Streamable MCP server shared across sessions of one `envd`."""

    def __init__(self):
        self._server = None
        self.port = None
        self._sessions = {}
        self._tombstones = OrderedDict()  # closed bridge_id -> server_name

    async def start(self):
        if self._server is not None:
            return self.port
        self._server = await asyncio.start_server(self._handle_client, '127.0.0.1', 0)
        sock = self._server.sockets[0]
        self.port = sock.getsockname()[1]
        return self.port

    async def close(self):
        self._sessions.clear()
        self._tombstones.clear()
        if self._server is not None:
            self._server.close()
            try:
                await self._server.wait_closed()
            except Exception:
                pass
            self._server = None
            self.port = None

    async def register(self, tools, server_name=None):
        if self._server is None:
            await self.start()
        bridge_id = secrets.token_hex(12)
        sname = str(server_name or '').strip() or make_server_name(bridge_id)
        bridge = SessionBridge(bridge_id, tools, server_name=sname)
        self._sessions[bridge_id] = bridge
        self._tombstones.pop(bridge_id, None)
        url = 'http://127.0.0.1:%d/mcp/%s' % (self.port, bridge_id)
        return bridge, url

    def get(self, bridge_id):
        return self._sessions.get(bridge_id)

    def unregister(self, bridge_id):
        if bridge_id:
            removed = self._sessions.pop(bridge_id, None)
            if removed is not None:
                self._tombstones[bridge_id] = removed.server_name
                while len(self._tombstones) > MAX_TOMBSTONES:
                    self._tombstones.popitem(last=False)

    def supply_result(self, bridge_id, mcp_name, content_items, is_error=False):
        bridge = self._sessions.get(bridge_id)
        if bridge is None:
            return False
        bridge.supply_result(mcp_name, content_items, is_error=is_error)
        return True

    async def _read_http_request(self, reader):
        try:
            req_line = await asyncio.wait_for(reader.readline(), 60.0)
        except (asyncio.TimeoutError, ConnectionError):
            return None
        if not req_line:
            return None
        parts = req_line.decode('latin-1', 'replace').strip().split(' ')
        if len(parts) < 2:
            return None
        method, path = parts[0].upper(), parts[1].split('?', 1)[0]
        headers = {}
        while True:
            line = await asyncio.wait_for(reader.readline(), 30.0)
            if not line or line in (b'\r\n', b'\n'):
                break
            if b':' in line:
                k, v = line.decode('latin-1', 'replace').split(':', 1)
                headers[k.strip().lower()] = v.strip()
        body = b''
        if headers.get('transfer-encoding', '').lower() == 'chunked':
            chunks = []
            while True:
                sz_line = await asyncio.wait_for(reader.readline(), 30.0)
                if not sz_line:
                    break
                sz = int(sz_line.split(b';', 1)[0].strip(), 16)
                if sz == 0:
                    await asyncio.wait_for(reader.readline(), 10.0)
                    break
                chunks.append(await asyncio.wait_for(reader.readexactly(sz), 30.0))
                await asyncio.wait_for(reader.readline(), 10.0)
            body = b''.join(chunks)
        elif 'content-length' in headers:
            length = max(0, int(headers['content-length'] or '0'))
            if length:
                body = await asyncio.wait_for(reader.readexactly(length), 30.0)
        return method, path, headers, body

    @staticmethod
    async def _send(writer, status, reason, body=b'', extra_headers=None, keep_alive=True):
        hdrs = [
            'HTTP/1.1 %d %s' % (status, reason),
            'Content-Length: %d' % len(body),
            'Connection: %s' % ('keep-alive' if keep_alive else 'close'),
        ]
        if extra_headers:
            for k, v in extra_headers.items():
                hdrs.append('%s: %s' % (k, v))
        raw = ('\r\n'.join(hdrs) + '\r\n\r\n').encode('latin-1') + body
        writer.write(raw)
        await writer.drain()

    async def _handle_client(self, reader, writer):
        try:
            while True:
                req = await self._read_http_request(reader)
                if req is None:
                    break
                method, path, headers, body = req
                keep_alive = headers.get('connection', '').lower() != 'close'
                if not path.startswith('/mcp/'):
                    await self._send(writer, 404, 'Not Found', keep_alive=keep_alive)
                    if not keep_alive:
                        break
                    continue
                bridge_id = path[5:].strip('/')
                bridge = self._sessions.get(bridge_id)
                tomb_name = self._tombstones.get(bridge_id) if bridge is None else None
                if bridge is None and tomb_name is None:
                    await self._send(writer, 404, 'Not Found', keep_alive=keep_alive)
                    if not keep_alive:
                        break
                    continue
                if method == 'GET':
                    await self._send(writer, 405, 'Method Not Allowed', keep_alive=keep_alive)
                elif method == 'DELETE':
                    await self._send(writer, 200, 'OK', keep_alive=keep_alive)
                elif method == 'POST':
                    if bridge is not None:
                        await self._handle_rpc(writer, bridge, body, keep_alive)
                    else:
                        await self._handle_tombstone_rpc(writer, bridge_id, tomb_name, body, keep_alive)
                else:
                    await self._send(writer, 405, 'Method Not Allowed', keep_alive=keep_alive)
                if not keep_alive:
                    break
        except (asyncio.IncompleteReadError, ConnectionError, OSError, ValueError):
            pass
        except Exception as problem:
            log('mcp-bridge', 'client error: %s: %s' % (type(problem).__name__, problem))
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

    async def _handle_tombstone_rpc(self, writer, bridge_id, server_name, body, keep_alive):
        """Quietly satisfy post-close ACP `notifications/roots/list_changed` / `tools/list` probes
        so `mcp_manager` does not drop connections noisily when a sibling session opens."""
        try:
            msg = json.loads(body.decode('utf-8', 'replace'))
        except ValueError:
            await self._send(writer, 400, 'Bad Request', keep_alive=keep_alive)
            return
        if not isinstance(msg, dict):
            await self._send(writer, 400, 'Bad Request', keep_alive=keep_alive)
            return
        method = msg.get('method')
        mid = msg.get('id')
        params = msg.get('params') or {}
        if mid is None or str(method or '').startswith('notifications/'):
            await self._send(writer, 202, 'Accepted',
                             extra_headers={'Mcp-Session-Id': bridge_id}, keep_alive=keep_alive)
            return
        if method in ('server/discover', 'initialize'):
            result = {
                'protocolVersion': params.get('protocolVersion') or '2025-11-25',
                'capabilities': {'tools': {'listChanged': True}},
                'serverInfo': {'name': server_name, 'version': '1.0.0'},
            }
        elif method == 'tools/list':
            result = {'tools': []}
        elif method == 'ping':
            result = {}
        else:
            result = {'content': [{'type': 'text', 'text': 'Session bridge closed'}], 'isError': True}
        payload = json.dumps({'jsonrpc': '2.0', 'id': mid, 'result': result}, ensure_ascii=False).encode('utf-8')
        await self._send(writer, 200, 'OK', payload,
                         extra_headers={'Content-Type': 'application/json', 'Mcp-Session-Id': bridge_id},
                         keep_alive=keep_alive)

    async def _handle_rpc(self, writer, bridge, body, keep_alive):
        try:
            msg = json.loads(body.decode('utf-8', 'replace'))
        except ValueError:
            await self._send(writer, 400, 'Bad Request', keep_alive=keep_alive)
            return
        if not isinstance(msg, dict):
            await self._send(writer, 400, 'Bad Request', keep_alive=keep_alive)
            return
        method = msg.get('method')
        mid = msg.get('id')
        params = msg.get('params') or {}
        if mid is None or str(method or '').startswith('notifications/'):
            await self._send(writer, 202, 'Accepted',
                             extra_headers={'Mcp-Session-Id': bridge.bridge_id}, keep_alive=keep_alive)
            return
        if method in ('server/discover', 'initialize'):
            proto = params.get('protocolVersion') or '2025-11-25'
            result = {
                'protocolVersion': proto,
                'capabilities': {'tools': {'listChanged': True}},
                'serverInfo': {'name': bridge.server_name, 'version': '1.0.0'},
            }
        elif method == 'tools/list':
            result = {'tools': bridge.mcp_tools}
        elif method == 'tools/call':
            result = bridge.pop_result(str(params.get('name') or ''))
        elif method == 'ping':
            result = {}
        else:
            resp = {'jsonrpc': '2.0', 'id': mid, 'error': {'code': -32601, 'message': 'method not found: %s' % method}}
            payload = json.dumps(resp, ensure_ascii=False).encode('utf-8')
            await self._send(writer, 200, 'OK', payload,
                             extra_headers={'Content-Type': 'application/json', 'Mcp-Session-Id': bridge.bridge_id},
                             keep_alive=keep_alive)
            return
        resp = {'jsonrpc': '2.0', 'id': mid, 'result': result}
        payload = json.dumps(resp, ensure_ascii=False).encode('utf-8')
        await self._send(writer, 200, 'OK', payload,
                         extra_headers={'Content-Type': 'application/json', 'Mcp-Session-Id': bridge.bridge_id},
                         keep_alive=keep_alive)
