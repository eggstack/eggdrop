"""Versioned RSGI interfaces over the native EggServe bridge."""
import asyncio
from collections.abc import Mapping
import contextlib
from dataclasses import dataclass, replace
import inspect
import os
import threading
from urllib.parse import unquote_to_bytes

from . import Server, ThreadedServer, _STREAM_CHUNK
from ._listener import _UNSET
from ._limits import validate_limits
from ._threaded import _Worker
from ._wsgi import _TOKEN


class ProtocolError(RuntimeError):
    """Invalid operation on the request protocol."""


class ProtocolClosed(RuntimeError):
    """The peer or server closed the request stream."""


@dataclass(frozen=True, slots=True)
class Headers(Mapping):
    _pairs: tuple[tuple[str, str | None], ...]

    @classmethod
    def _from_wire(cls, pairs):
        def value(raw):
            if all(32 <= octet <= 126 or octet == 9 for octet in raw):
                return raw.decode("ascii")
            return None
        return cls(tuple((name.decode("ascii").lower(), value(raw)) for name, raw in pairs))

    def __iter__(self):
        return iter(dict.fromkeys(name for name, _ in self._pairs))

    def __len__(self):
        return len(set(name for name, _ in self._pairs))

    def __getitem__(self, name):
        for key, value in self._pairs:
            if key == name.lower():
                return value if value is not None else ""
        raise KeyError(name)

    def get(self, name, default=None):
        for key, value in self._pairs:
            if key == name.lower():
                return value if value is not None else default
        return default

    def get_all(self, name):
        return [value for key, value in self._pairs if key == name.lower() and value is not None]

    def keys(self):
        return list(self)

    def values(self):
        return [value for _, value in self._pairs if value is not None]

    def items(self):
        return [(key, value) for key, value in self._pairs if value is not None]


def _address(address):
    if address is None:
        return ""
    host, port = address
    return f"[{host}]:{port}" if ":" in host else f"{host}:{port}"


@dataclass(frozen=True, slots=True)
class Scope:
    proto: str
    rsgi_version: str
    http_version: str
    server: str
    client: str
    scheme: str
    method: str
    path: str
    query_string: str
    headers: Headers
    authority: str | None

    @classmethod
    def _from_raw(cls, raw):
        ws = raw.get("type") == "websocket"
        return cls(
            "ws" if ws else "http", "1.6", "1" if raw["http_version"] == "1.0" else raw["http_version"],
            _address(raw["server"]), _address(raw["client"]), ("https" if raw["scheme"] == "wss" else "http") if ws else raw["scheme"],
            "GET" if ws else raw["method"], unquote_to_bytes(raw["raw_path"]).decode("utf-8", "replace"),
            raw["query_string"].decode("ascii"), Headers._from_wire(raw["headers"]), None,
        )


def _headers(status, headers, limits):
    if type(status) is not int or not 200 <= status <= 599:
        raise ProtocolError("invalid response status")
    pairs = []
    total = 0
    length = None
    for name, value in headers:
        if not isinstance(name, str) or not _TOKEN.fullmatch(name):
            raise ProtocolError("invalid response header name")
        key = name.lower()
        if key == "transfer-encoding":
            raise ProtocolError("transfer coding is runtime-owned")
        if not isinstance(value, str) or any(ord(ch) < 32 and ch != "\t" or ord(ch) == 127 for ch in value):
            raise ProtocolError("invalid response header value")
        if key == "content-length":
            if length is not None or not value.isascii() or not value.isdigit():
                raise ProtocolError("invalid response length")
            length = int(value)
            if length > 2**64 - 1:
                raise ProtocolError("invalid response length")
        pair = (key.encode("ascii"), value.encode("utf-8"))
        total += len(pair[0]) + len(pair[1])
        if len(pairs) >= limits.max_response_header_fields or total > limits.max_response_header_bytes:
            raise ProtocolError("response headers exceed limit")
        pairs.append(pair)
    return pairs, length


class HTTPProtocol:
    """Single HTTP request; direct synchronous response commitment, async I/O."""

    def __init__(self, responder, disconnected, method, limits=None):
        self._limits = validate_limits(limits)
        self._responder = responder
        self._disconnected = disconnected
        self._method = method
        self._loop = asyncio.get_running_loop()
        self._mode = None
        self._pending_read = None
        self._read_lock = asyncio.Lock()
        self._eof = False
        self._state = "open"
        self._transport = None
        self._file_task = None

    def _claim(self, mode):
        if self._mode is not None:
            raise ProtocolError("request body already claimed")
        if self._state != "open":
            raise ProtocolError("upload unavailable after response commitment")
        self._mode = mode

    def __call__(self):
        self._claim("whole")
        return self._read_all()

    async def _read_all(self):
        body = bytearray()
        while not self._eof:
            body.extend(await self._read_chunk())
            if len(body) > self._limits.max_request_body_bytes:
                raise ProtocolClosed("request body exceeds limit")
        return bytes(body)

    def __aiter__(self):
        self._claim("iterator")
        return self

    async def __anext__(self):
        if self._mode != "iterator" or self._eof:
            raise StopAsyncIteration
        chunk = await self._read_chunk()
        if self._eof and not chunk:
            raise StopAsyncIteration
        return chunk

    async def _read_chunk(self):
        async with self._read_lock:
            if self._state != "open" or self._disconnected.is_set() or self._responder.closed:
                raise ProtocolClosed("request body interrupted")
            if self._eof:
                return b""
            if self._pending_read is None:
                future = self._loop.create_future()

                def settle(kind, chunk):
                    if not future.done():
                        future.set_result((kind, chunk))

                def notify(kind, chunk):
                    self._loop.call_soon_threadsafe(settle, kind, chunk)

                if not self._responder.request_read(notify):
                    raise ProtocolClosed("request body interrupted")
                self._pending_read = future
            stop = asyncio.create_task(self._disconnected.wait())
            try:
                await asyncio.wait({self._pending_read, stop}, return_when=asyncio.FIRST_COMPLETED)
                if self._disconnected.is_set() or self._responder.closed:
                    raise ProtocolClosed("request body interrupted")
                kind, chunk = self._pending_read.result()
                self._pending_read = None
                if kind in ("disconnect", "abandoned"):
                    raise ProtocolClosed("request body interrupted")
                self._eof = kind == "eof"
                return chunk
            finally:
                stop.cancel()

    async def client_disconnect(self):
        await self._disconnected.wait()

    def response_empty(self, status=200, headers=()):
        self.response_bytes(status, headers, b"")

    def response_str(self, status=200, headers=(), body=""):
        if not isinstance(body, str):
            raise TypeError("body must be str")
        self.response_bytes(status, headers, body.encode("utf-8"))

    def response_bytes(self, status=200, headers=(), body=b""):
        if self._state != "open":
            return
        if not isinstance(body, bytes):
            raise TypeError("body must be bytes")
        pairs, length = _headers(status, headers, self._limits)
        if len(body) > self._limits.max_buffered_response_bytes:
            raise ProtocolError("buffered response exceeds limit; use response_stream")
        if self._method == "HEAD":
            self._responder.complete_head(status, pairs, len(body) if length is None else length)
        elif status in (204, 205, 304):
            self._responder.complete(status, pairs, body)
        else:
            if length is not None and length != len(body):
                raise ProtocolError("response length mismatch")
            self._responder.complete(status, pairs, body)
        self._state = "done"

    def response_file(self, status, headers, file):
        self._response_file(status, headers, file, None, None)

    def response_file_range(self, status, headers, file, start, end):
        if self._state != "open":
            return
        if type(start) is not int or type(end) is not int or not 0 <= start < end <= 2**64 - 1:
            raise ValueError("invalid file range")
        self._response_file(status, headers, file, start, end)

    def _response_file(self, status, headers, file, start, end):
        if self._state != "open":
            return
        pairs, length = _headers(status, headers, self._limits)
        path = os.fspath(file)
        if not isinstance(path, str):
            raise TypeError("file response path must be str")
        self._file_task = asyncio.create_task(asyncio.to_thread(
            self._responder.complete_file, status, pairs, path, start, end, length
        ))
        self._state = "file"

    def response_stream(self, status=200, headers=(), *, abortable=False):
        if self._state != "open":
            raise ProtocolError("response already committed")
        pairs, length = _headers(status, headers, self._limits)
        suppressed = self._method == "HEAD" or status in (204, 205, 304)
        if not suppressed:
            if abortable:
                self._responder.start_abortable_stream(status, pairs)
            else:
                self._responder.start_stream(status, pairs)
        transport = _HTTPStream(self, status, pairs, length, suppressed, abortable)
        self._transport = transport
        self._state = "stream"
        return transport

    async def _finish(self):
        if self._state == "file":
            await self._finish_file()
        elif self._state == "open":
            self._responder.complete(500, [], b"")
        elif self._state == "stream":
            self._transport._finish()
        self._state = "done"

    async def _finish_file(self):
        try:
            await asyncio.shield(self._file_task)
        except FileNotFoundError:
            if not self._responder.closed:
                self._responder.complete(404, [], b"")
        except Exception:
            if not self._responder.closed:
                self._responder.complete(500, [], b"")
        self._state = "done"

    def _fail(self):
        if self._state == "open":
            self._responder.complete(500, [], b"")
        elif self._state == "stream":
            self._responder.fail()
        self._state = "done"

    def _close_read(self):
        if self._pending_read is not None and not self._pending_read.done():
            self._pending_read.cancel()


class _HTTPStream:
    def __init__(self, protocol, status, headers, length, suppressed, abortable):
        self._protocol = protocol
        self._status = status
        self._headers = headers
        self._length = length
        self._suppressed = suppressed
        self._abortable = abortable
        self._pending_writable = None
        self._sent = 0
        self._lock = asyncio.Lock()

    def _abort(self):
        p = self._protocol
        if not self._abortable or self._suppressed or p._state != "stream":
            return False
        if not p._responder.abort_stream():
            return False
        p._state = "aborted"
        if self._pending_writable is not None:
            self._pending_writable.set()
        return True

    async def send_str(self, data):
        if not isinstance(data, str):
            raise TypeError("data must be str")
        await self.send_bytes(data.encode("utf-8"))

    async def send_bytes(self, data):
        if not isinstance(data, bytes):
            raise TypeError("data must be bytes")
        p = self._protocol
        async with self._lock:
            if p._state != "stream" or p._disconnected.is_set():
                raise ProtocolClosed("response stream closed")
            if self._length is not None and not self._suppressed and self._sent + len(data) > self._length:
                raise ProtocolError("response exceeds declared length")
            try:
                if not self._suppressed:
                    for offset in range(0, len(data), _STREAM_CHUNK):
                        chunk = data[offset:offset + _STREAM_CHUNK]
                        while True:
                            ready = asyncio.Event()
                            if p._state != "stream" or p._responder.closed or p._disconnected.is_set():
                                raise ProtocolClosed("response stream closed")
                            if p._responder.try_chunk(chunk, lambda event=ready: p._loop.call_soon_threadsafe(event.set)):
                                break
                            if self._abortable:
                                self._pending_writable = ready
                            stop = asyncio.create_task(p._disconnected.wait())
                            capacity = asyncio.create_task(ready.wait())
                            try:
                                await asyncio.wait({stop, capacity}, return_when=asyncio.FIRST_COMPLETED)
                            finally:
                                stop.cancel()
                                capacity.cancel()
                                self._pending_writable = None
                        self._sent += len(chunk)
                else:
                    self._sent += len(data)
            except BaseException:
                # Interrupted writes may have emitted a partial chunk sequence.
                if not self._abortable or p._state == "stream":
                    with contextlib.suppress(RuntimeError):
                        p._fail()
                raise


    def _finish(self):
        p = self._protocol
        if self._suppressed:
            if p._method == "HEAD":
                length = self._sent if self._length is None else self._length
                p._responder.complete_head(self._status, self._headers, length)
            else:
                p._responder.complete(self._status, self._headers, b"")
        else:
            if self._length is not None and self._sent != self._length:
                raise ProtocolError("response shorter than declared length")
            p._responder.finish_stream()


class _RSGIOwner(Server):
    _rsgi_version = "1.6"
    async def _run_websocket(self, raw_scope, responder, disconnected):
        from ._rsgi_websocket import run_websocket
        await run_websocket(self, raw_scope, responder, disconnected)

    async def _run(self, raw_scope, responder, disconnected, receive_done):
        if responder.closed:
            responder.release_app()
            return
        protocol = HTTPProtocol(responder, disconnected, raw_scope["method"], self.limits)

        async def invoke():
            try:
                scope = Scope._from_raw(raw_scope)
                if self._rsgi_version == "2.0":
                    from ._rsgi2 import HTTPProtocol2
                    await self.app(replace(scope, rsgi_version="2.0"), HTTPProtocol2(protocol))
                else:
                    await self.app(scope, protocol)
            except BaseException as error:
                if isinstance(error, (Exception, asyncio.CancelledError)):
                    raise
                raise RuntimeError("RSGI application aborted") from None

        app_task = asyncio.create_task(invoke())
        disconnect = asyncio.create_task(disconnected.wait())
        try:
            done, _ = await asyncio.wait({app_task, disconnect}, return_when=asyncio.FIRST_COMPLETED)
            if app_task not in done:
                # Give a disconnect watcher its notification before cancellation.
                await asyncio.sleep(0)
                return
            await app_task
            await protocol._finish()
        except asyncio.CancelledError:
            raise
        except Exception:
            with contextlib.suppress(RuntimeError, ValueError):
                if protocol._state == "file":
                    await protocol._finish_file()
                else:
                    protocol._fail()
        finally:
            for task in (app_task, disconnect):
                if not task.done():
                    task.cancel()
            owned = [app_task, disconnect]
            if protocol._file_task is not None:
                # A canceled to_thread waiter cannot stop a file open.
                owned.append(protocol._file_task)
            cleanup = asyncio.gather(*owned, return_exceptions=True)
            interrupted = False
            while not cleanup.done():
                try:
                    await asyncio.shield(cleanup)
                except asyncio.CancelledError:
                    interrupted = True
            protocol._close_read()
            protocol._state = "done"
            responder.release_app()
            if interrupted:
                raise asyncio.CancelledError


class _RSGIWorker(_Worker):
    def __init__(self, supervisor, index):
        super().__init__(supervisor, index)
        self._halt = threading.Event()
        self._exit_error = None

    def _thread_main(self):
        initialized = False
        target = None
        try:
            self.loop = asyncio.new_event_loop()
            asyncio.set_event_loop(self.loop)
            target = self.supervisor.app()
            handler = getattr(target, "__rsgi__", target)
            if not callable(handler):
                raise TypeError("RSGI application must be callable")
            self.owner = _RSGIOwner(handler, lifespan="off", limits=self.supervisor.limits)
            self.owner._loop = self.loop
            self.owner._rsgi_version = self.supervisor.rsgi_version
            self._hook(target, "__rsgi_init__")
            initialized = True
            self.ready.set_result(None)
            if not self._halt.is_set():
                self.loop.run_forever()
                if not self.stopping:
                    self.supervisor._worker_failed()
                    self.loop.run_forever()
        except BaseException as error:
            self._exit_error = RuntimeError(f"RSGI worker failed: {type(error).__name__}")
            if not self.ready.done():
                self.ready.set_exception(self._exit_error)
            elif not self.stopping:
                self.supervisor._worker_failed()
        finally:
            if self.loop is not None:
                try:
                    if initialized and self.owner is not None and not self.owner._tasks:
                        self._hook(target, "__rsgi_del__")
                    self.loop.run_until_complete(self.loop.shutdown_asyncgens())
                    self.loop.run_until_complete(self.loop.shutdown_default_executor())
                except BaseException as error:
                    self._exit_error = RuntimeError(f"RSGI cleanup failed: {type(error).__name__}")
                finally:
                    self.loop.close()

    def _hook(self, target, name):
        hook = getattr(target, name, None)
        if hook is not None:
            result = hook() if self.supervisor.rsgi_version == "2.0" else hook(self.loop)
            if inspect.isawaitable(result):
                if inspect.iscoroutine(result):
                    result.close()
                raise TypeError("RSGI lifecycle hooks must be synchronous")

    async def start_application(self):
        # RSGI 1.6 hooks receive a stopped event loop before readiness.
        return None

    async def stop(self):
        if not self.ready.done() or self._halt.is_set():
            self._halt.set()
            await asyncio.to_thread(self.thread.join, 2)
            if self.thread.is_alive():
                raise RuntimeError("RSGI initialization did not drain")
        else:
            await super().stop()
        if self._exit_error is not None:
            raise self._exit_error


class RSGIServer(ThreadedServer):
    """Serve RSGI 1.6, or the opt-in RSGI 2.0 HTTP preview."""

    _websockets = True
    _http_duplex = False

    def __init__(self, app, *, workers=1, app_factory=False, host=_UNSET,
                 port=_UNSET, max_tasks=16, lifecycle_timeout=10.0, limits=None, listener=None,
                 graceful_shutdown_timeout=0, proxy_policy=None, rsgi_version="1.6"):
        if type(rsgi_version) is not str or rsgi_version not in ("1.6", "2.0"):
            raise ValueError("rsgi_version must be 1.6 or 2.0")
        self._rsgi_version = rsgi_version
        self._websockets = rsgi_version == "1.6"
        if app_factory:
            factory = app
        else:
            if not callable(getattr(app, "__rsgi__", app)):
                raise TypeError("RSGI application must be callable")
            factory = lambda: app
        super().__init__(factory, app_factory=True, workers=workers, host=host,
                         port=port, max_tasks=max_tasks, lifespan="off",
                         lifespan_timeout=lifecycle_timeout, limits=limits, listener=listener,
                         graceful_shutdown_timeout=graceful_shutdown_timeout, proxy_policy=proxy_policy)

    @property
    def rsgi_version(self):
        return self._rsgi_version

    def _create_worker(self, index):
        return _RSGIWorker(self, index)

    def _ready_timeout(self):
        return self.lifespan_timeout + 2


from ._rsgi_websocket import WebsocketMessage, WebsocketMessageType, WebsocketProtocol, WebsocketTransport
