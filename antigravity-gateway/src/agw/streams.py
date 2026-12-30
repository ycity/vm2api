"""Byte piping between two open streams."""
import asyncio
import contextlib


class PrefixedReader:
    """Yields some already-buffered bytes before touching the underlying stream."""

    def __init__(self, reader, prefix):
        self.reader = reader
        self.buffer = bytes(prefix)

    async def read(self, size=-1):
        if self.buffer:
            if size is None or size <= 0:
                data, self.buffer = self.buffer, b''
            else:
                data, self.buffer = self.buffer[:size], self.buffer[size:]
            return data
        return await self.reader.read(size)


async def pipe(reader, writer):
    """Copy one direction. On EOF tell the far end no more data is coming; the other direction stays open."""
    try:
        while True:
            data = await reader.read(65536)
            if not data:
                break
            writer.write(data)
            await writer.drain()
    except (OSError, RuntimeError):
        pass
    finally:
        try:
            if writer.can_write_eof():
                writer.write_eof()
        except (OSError, RuntimeError):
            pass


def close(writer):
    try:
        writer.close()
    except Exception:
        pass


async def bridge(first, second):
    """Join two open streams; returns once both sides have finished talking."""
    one_way = asyncio.create_task(pipe(first[0], second[1]))
    try:
        await pipe(second[0], first[1])
        await one_way
    finally:
        if not one_way.done():
            one_way.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await asyncio.gather(one_way, return_exceptions=True)
        close(first[1])
        close(second[1])
