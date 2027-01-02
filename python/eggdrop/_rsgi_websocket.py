"""RSGI 1.6 message and transport interface."""
import asyncio
import contextlib
from dataclasses import dataclass, replace
from enum import IntEnum

from ._limits import validate_limits
from .rsgi import ProtocolClosed, ProtocolError, Scope


class WebsocketMessageType(IntEnum):
    close = 0
    bytes = 1
    string = 2


@dataclass(frozen=True, slots=True)
class WebsocketMessage:
    kind: WebsocketMessageType
    data: bytes | str | None


class WebsocketProtocol:
    """A single WebSocket handshake and connection."""

    def __init__(self, responder, disconnected, limits=None):
        self._limits = validate_limits(limits)
        self._responder = responder
        self._disconnected = disconnected
        self._loop = asyncio.get_running_loop()
        self._decision = "open"
        self._closed = False
        self._ready = None
        self._close_task = None
        self._pending_read = None
        self._read_lock = asyncio.Lock()
        self._write_lock = asyncio.Lock()
        self._received_close = False

    def _new_result(self):
        future = self._loop.create_future()

        def settle(*args):
            if not future.done():
                future.set_result(args)

        def notify(*args):
            self._loop.call_soon_threadsafe(settle, *args)

        return future, notify

    async def _wait_result(self, future):
        stop = asyncio.create_task(self._disconnected.wait())
        try:
            await asyncio.wait({future, stop}, return_when=asyncio.FIRST_COMPLETED)
            return future.result() if future.done() else None
        finally:
            stop.cancel()
            await asyncio.gather(stop, return_exceptions=True)

    def _native_closed(self):
        return self._responder.closed or self._disconnected.is_set()

    async def accept(self):
        if self._closed or self._native_closed():
            raise ProtocolClosed("WebSocket closed")
        if self._decision != "open":
            raise ProtocolError("handshake already decided")
        future, notify = self._new_result()
        try:
            self._responder.accept(None, [], notify)
        except (RuntimeError, ValueError) as error:
            raise ProtocolClosed("WebSocket upgrade failed") from error
        self._decision = "accepting"
        self._ready = future
        if await self._wait_result(future) is None or self._closed:
            raise ProtocolClosed("WebSocket upgrade closed")
        self._decision = "accepted"
        return WebsocketTransport(self)

    def close(self, status=None):
        if self._closed:
            return
        if status is None:
            status = 403
        if type(status) is not int or (self._decision == "open" and not 200 <= status <= 599):
            raise ProtocolError("invalid denial status")
        self._closed = True
        if self._native_closed():
            return
        if self._decision == "open":
            self._decision = "denied"
            try:
                self._responder.deny_status(status)
            except RuntimeError as error:
                raise ProtocolClosed("WebSocket handshake closed") from error
        else:
            self._close_task = self._loop.create_task(self._close_wire(False))

    async def _close_wire(self, failed):
        if self._ready is not None and await self._wait_result(self._ready) is None:
            return
        async with self._write_lock:
            if not self._native_closed():
                with contextlib.suppress(ProtocolClosed):
                    kind, code = self._wire_close_message(failed)
                    await self._write(kind, code=code)

    def _wire_close_message(self, failed):
        return ("close", 1011) if failed else ("close_empty", 1000)

    async def _write(self, kind, data=b"", code=1000):
        future, notify = self._new_result()
        try:
            self._responder.send_message(kind, data, code, "", notify)
        except RuntimeError as error:
            raise ProtocolClosed("WebSocket closed") from error
        result = await self._wait_result(future)
        if result is None or result[0] != "ok":
            raise ProtocolClosed("WebSocket closed")

    async def _send(self, kind, data):
        if self._closed or self._native_closed():
            raise ProtocolClosed("WebSocket closed")
        if self._write_lock.locked():
            raise ProtocolError("WebSocket send already pending")
        async with self._write_lock:
            if self._closed or self._native_closed():
                raise ProtocolClosed("WebSocket closed")
            try:
                await self._write(kind, data)
            except asyncio.CancelledError:
                # The write may already be committed. Never queue a replay.
                self.close()
                raise

    def _close_message(self):
        if self._responder.peer_closed and not self._received_close and not self._closed:
            self._received_close = True
            return WebsocketMessage(WebsocketMessageType.close, None)
        raise ProtocolClosed("WebSocket closed")

    async def _receive(self):
        if self._read_lock.locked():
            raise ProtocolError("WebSocket receive already pending")
        async with self._read_lock:
            if self._closed:
                raise ProtocolClosed("WebSocket closed")
            if self._pending_read is None:
                if self._native_closed():
                    return self._close_message()
                future, notify = self._new_result()
                if not self._responder.request_read(notify):
                    return self._close_message()
                self._pending_read = future
            result = await self._wait_result(self._pending_read)
            self._pending_read = None
            if result is None:
                return self._close_message()
            kind, data = result
            if kind == "text":
                return WebsocketMessage(WebsocketMessageType.string, data.decode("utf-8"))
            if kind == "bytes":
                return WebsocketMessage(WebsocketMessageType.bytes, data)
            return self._close_message()

    async def _finish(self, failed=False):
        if not self._closed:
            if failed and not self._native_closed():
                self._closed = True
                if self._decision == "open":
                    self._decision = "denied"
                    self._responder.fail()
                else:
                    self._close_task = self._loop.create_task(self._close_wire(True))
            else:
                self.close()
        if self._close_task is not None:
            await self._close_task

    def _release(self):
        for future in (self._ready, self._pending_read):
            if future is not None and not future.done():
                future.cancel()
        self._closed = True
        self._responder.release_app()


class WebsocketTransport:
    """Bounded WebSocket message I/O on the application loop."""

    def __init__(self, protocol):
        self._protocol = protocol

    async def receive(self):
        return await self._protocol._receive()

    async def send_bytes(self, data):
        if not isinstance(data, bytes):
            raise TypeError("WebSocket bytes required")
        if len(data) > self._protocol._limits.max_websocket_message_bytes:
            raise ProtocolError("WebSocket message exceeds limit")
        await self._protocol._send("bytes", data)

    async def send_str(self, data):
        if not isinstance(data, str):
            raise TypeError("WebSocket string required")
        if len(data) > self._protocol._limits.max_websocket_message_bytes:
            raise ProtocolError("WebSocket message exceeds limit")
        encoded = data.encode("utf-8")
        if len(encoded) > self._protocol._limits.max_websocket_message_bytes:
            raise ProtocolError("WebSocket message exceeds limit")
        await self._protocol._send("text", encoded)


async def run_websocket(owner, raw_scope, responder, disconnected):
    if responder.closed:
        responder.release_app()
        return
    version = owner._rsgi_version
    if version == "2.0":
        from ._rsgi2_websocket import WebsocketProtocol2
        protocol = WebsocketProtocol2(responder, disconnected, owner.limits)
    else:
        protocol = WebsocketProtocol(responder, disconnected, owner.limits)

    async def invoke():
        try:
            scope = Scope._from_raw(raw_scope)
            await owner.app(replace(scope, rsgi_version=version) if version == "2.0" else scope, protocol)
        except BaseException as error:
            if isinstance(error, (Exception, asyncio.CancelledError)):
                raise
            raise RuntimeError("RSGI application aborted") from None

    app = asyncio.create_task(invoke())
    stop = asyncio.create_task(disconnected.wait())
    try:
        done, _ = await asyncio.wait({app, stop}, return_when=asyncio.FIRST_COMPLETED)
        if app not in done:
            await asyncio.wait({app}, timeout=0.25)
            return
        await app
        await protocol._finish()
    except asyncio.CancelledError:
        raise
    except Exception:
        with contextlib.suppress(Exception):
            await protocol._finish(failed=True)
    finally:
        # Prevent cleanup from creating a new close task after ownership is collected.
        protocol._closed = True
        owned = [app, stop]
        if protocol._close_task is not None:
            owned.append(protocol._close_task)
        for task in owned:
            if not task.done():
                task.cancel()
        cleanup = asyncio.gather(*owned, return_exceptions=True)
        interrupted = False
        while not cleanup.done():
            try:
                await asyncio.shield(cleanup)
            except asyncio.CancelledError:
                interrupted = True
        protocol._release()
        if interrupted:
            raise asyncio.CancelledError
