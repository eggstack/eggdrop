"""RSGI 2.0 asyncio WebSocket binding."""

from ._rsgi_websocket import WebsocketProtocol, WebsocketTransport
from .rsgi import ProtocolClosed, ProtocolError


class WebsocketProtocol2(WebsocketProtocol):
    def __init__(self, responder, disconnected, limits=None):
        super().__init__(responder, disconnected, limits)
        self._writer_code = None

    async def accept(self):
        tx = await super().accept()
        return WebsocketReader(tx), WebsocketWriter(tx, self)

    def _wire_close_message(self, failed):
        if not failed and self._writer_code is not None:
            return "close", self._writer_code
        return super()._wire_close_message(failed)


class WebsocketReader:
    __slots__ = ("_inner",)

    def __init__(self, inner):
        self._inner = inner

    async def read(self):
        return await self._inner.receive()


class WebsocketWriter:
    __slots__ = ("_inner", "_protocol")

    def __init__(self, inner: WebsocketTransport, protocol):
        self._inner = inner
        self._protocol = protocol

    def _check_open(self):
        if self._protocol._writer_code is not None:
            raise ProtocolClosed("WebSocket writer closed")

    async def write_bytes(self, data):
        self._check_open()
        await self._inner.send_bytes(data)

    async def write_str(self, data):
        self._check_open()
        await self._inner.send_str(data)

    def close(self, code=1000):
        if type(code) is not int or not (
            1000 <= code <= 1003 or 1007 <= code <= 1009
            or 1011 <= code <= 1014 or 3000 <= code <= 4999
        ):
            raise ProtocolError("invalid WebSocket close code")
        if self._protocol._writer_code is None and not self._protocol._closed:
            self._protocol._writer_code = code
