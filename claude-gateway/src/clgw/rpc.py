"""Control channel between the gateway or the admin CLI and an environment daemon.

One Unix socket, one JSON object per line. A request is `{"id", "op", "params"}`; the answer is zero
or more `{"id", "type": "event", "event"}` lines followed by one `{"id", "type": "end", ...}` line.
Several requests may be in flight on one connection; events stay grouped by id and in order."""
import asyncio
import json
import os
import socket
import struct

MAX_LINE = 64 * 1024 * 1024


class RpcError(Exception):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code


class Connection:
    def __init__(self, reader, writer):
        self.reader = reader
        self.writer = writer

    async def send(self, message):
        self.writer.write(json.dumps(message, ensure_ascii=False).encode('utf-8') + b'\n')
        await self.writer.drain()

    async def recv(self):
        try:
            line = await self.reader.readline()
        except (OSError, ValueError):
            return None
        try:
            return json.loads(line) if line else None
        except ValueError:
            return {}

    def peer_uid(self):
        sock = self.writer.get_extra_info('socket')
        size = struct.calcsize('3i')
        return struct.unpack('3i', sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, size))[1]

    def close(self):
        try:
            self.writer.close()
        except Exception:
            pass


class Server:
    """Serves one Unix socket. `dispatch(connection, request, emit)` runs once per request."""

    def __init__(self, path, dispatch, allowed_uids, gid=None, mode=0o660):
        self.path = str(path)
        self.dispatch = dispatch
        self.allowed_uids = set(allowed_uids)
        self.gid = gid
        self.mode = mode
        self.server = None
        self._connections = set()

    def close(self):
        for conn in list(self._connections):
            conn.close()
        if self.server is not None:
            self.server.close()

    async def start(self):
        if os.path.exists(self.path):
            os.unlink(self.path)
        self.server = await asyncio.start_unix_server(self._client, path=self.path, limit=MAX_LINE)
        os.chmod(self.path, self.mode)
        if self.gid is not None:
            os.chown(self.path, -1, self.gid)

    async def _client(self, reader, writer):
        connection = Connection(reader, writer)
        try:
            allowed = connection.peer_uid() in self.allowed_uids
        except (OSError, ValueError, struct.error):
            allowed = False
        if not allowed:
            connection.close()
            return
        self._connections.add(connection)
        outbox = asyncio.Queue()
        sender = asyncio.create_task(self._send(connection, outbox))
        tasks = set()
        input_queues = {}

        def emit(event):
            outbox.put_nowait(event)

        try:
            while True:
                request = await connection.recv()
                if request is None:
                    break
                if not isinstance(request, dict):
                    continue
                if 'input' in request and 'op' not in request:
                    iq = input_queues.get(request.get('id'))
                    if iq is not None:
                        iq.put_nowait(request.get('input'))
                    continue
                if 'op' not in request:
                    continue
                rid = request.get('id')
                iq = asyncio.Queue()
                input_queues[rid] = iq
                request['_input_queue'] = iq
                if request.get('exclusive'):
                    try:
                        await self._run(connection, request, emit)
                    finally:
                        input_queues.pop(rid, None)
                    continue
                task = asyncio.create_task(self._run(connection, request, emit))
                tasks.add(task)

                def _cleanup(t, key=rid):
                    tasks.discard(t)
                    input_queues.pop(key, None)

                task.add_done_callback(_cleanup)
        except (OSError, ValueError):
            pass
        finally:
            for task in tasks:
                task.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            outbox.put_nowait(None)
            await asyncio.gather(sender, return_exceptions=True)
            self._connections.discard(connection)
            connection.close()

    async def _send(self, connection, outbox):
        while True:
            message = await outbox.get()
            if message is None:
                return
            try:
                await connection.send(message)
            except OSError:
                return

    async def _run(self, connection, request, emit):
        rid = request.get('id')

        def send(event):
            emit({'id': rid, 'type': 'event', 'event': event})

        try:
            result = await self.dispatch(connection, request, send)
            emit({'id': rid, 'type': 'end', 'ok': True, 'result': result})
        except asyncio.CancelledError:
            raise
        except Exception as problem:
            emit({'id': rid, 'type': 'end', 'ok': False,
                  'error': problem.code if isinstance(problem, RpcError) else type(problem).__name__,
                  'message': str(problem)[:500]})


class Client:
    """One connection, any number of calls in flight."""

    def __init__(self, reader, writer):
        self.connection = Connection(reader, writer)
        self.next_id = 1
        self.calls = {}
        self.reader = None
        self.failure = None

    @classmethod
    async def connect(cls, path, timeout=15):
        reader, writer = await asyncio.wait_for(asyncio.open_unix_connection(str(path), limit=MAX_LINE), timeout)
        return cls(reader, writer)

    def close(self):
        self.connection.close()
        if self.reader is not None:
            self.reader.cancel()

    def closed(self):
        return (self.failure is not None or self.connection.writer.is_closing()
                or (self.reader is not None and self.reader.done()))

    async def _read(self):
        while True:
            message = await self.connection.recv()
            if message is None:
                self.failure = RpcError('closed', 'the environment daemon closed the connection')
                for inbox in self.calls.values():
                    inbox.put_nowait(None)
                return
            inbox = self.calls.get(message.get('id') if isinstance(message, dict) else None)
            if inbox is not None:
                inbox.put_nowait(message)

    async def call(self, op, params=None, on_event=None, inputs=None, timeout=None, exclusive=False):
        if self.closed():
            raise RpcError('not-sent', 'the environment daemon closed the connection')
        rid = self.next_id
        self.next_id += 1
        request = {'id': rid, 'op': op, 'params': params or {}}
        if exclusive:
            request['exclusive'] = True
        inbox = asyncio.Queue()
        self.calls[rid] = inbox
        if self.reader is None:
            self.reader = asyncio.create_task(self._read())
        pump = asyncio.create_task(self._pump(rid, inputs)) if inputs is not None else None
        try:
            try:
                await self.connection.send(request)
            except OSError:
                self.failure = self.failure or RpcError('closed', 'the environment daemon closed the connection')
                raise RpcError('not-sent', 'the environment daemon closed the connection') from None
            while True:
                message = await asyncio.wait_for(inbox.get(), timeout)
                if message is None:
                    raise self.failure
                if message.get('type') == 'event':
                    if on_event is not None:
                        on_event(message.get('event') or {})
                elif message.get('type') == 'end':
                    if not message.get('ok'):
                        raise RpcError(message.get('error'), message.get('message'))
                    return message.get('result')
        finally:
            self.calls.pop(rid, None)
            if pump is not None:
                pump.cancel()
                await asyncio.gather(pump, return_exceptions=True)

    async def _pump(self, rid, inputs):
        while True:
            item = await inputs.get()
            await self.connection.send({'id': rid, 'input': item})
            if item is None:
                return
