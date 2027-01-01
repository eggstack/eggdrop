"""Asyncio binding for the RSGI 2.0 HTTP preview."""
import asyncio

from .rsgi import ProtocolClosed


class HTTPProtocol2:
    __slots__ = ("_inner",)

    def __init__(self, protocol):
        self._inner = protocol

    def read(self):
        return self._inner()

    def reader(self):
        self._inner._claim("iterator")
        return HTTPReader(self._inner)

    async def watch(self):
        await self._inner.client_disconnect()

    def write(self, status=200, headers=()):
        self._inner.response_empty(status, headers)

    def write_str(self, status=200, headers=(), body=""):
        if self._inner._state == "open":
            self._inner.response_str(status, headers, body)

    def write_bytes(self, status=200, headers=(), body=b""):
        self._inner.response_bytes(status, headers, body)

    def write_file(self, status, headers, file):
        self._inner.response_file(status, headers, file)

    def write_file_range(self, status, headers, file, start, end):
        self._inner.response_file_range(status, headers, file, start, end)

    def writer(self, status=200, headers=()):
        return HTTPWriter(self._inner.response_stream(status, headers, abortable=True))


class HTTPReader:
    __slots__ = ("_inner", "_lock", "_failed")

    def __init__(self, protocol):
        self._inner = protocol
        self._lock = asyncio.Lock()
        self._failed = False

    async def read(self):
        async with self._lock:
            if self._failed or self._inner._eof:
                raise ProtocolClosed("request reader closed")
            try:
                chunk = await self._inner._read_chunk()
            except Exception:
                self._failed = True
                raise
            return chunk, self._inner._eof

    async def __aiter__(self):
        while True:
            chunk, eof = await self.read()
            yield chunk
            if eof:
                break


class HTTPWriter:
    __slots__ = ("_inner",)

    def __init__(self, stream):
        self._inner = stream

    def abort(self):
        return self._inner._abort()

    async def write_bytes(self, data):
        await self._inner.send_bytes(data)

    async def write_str(self, data):
        await self._inner.send_str(data)
