"""ASGI and WSGI serving over EggServe’s HTTP/1.1 runtime."""
import asyncio
import contextlib
from pathlib import Path
from urllib.parse import unquote_to_bytes

from . import _native
from ._native import AdmissionSnapshot, PreboundListener
from ._listener import _UNSET, resolve_listener
from ._lifespan import Lifespan, validate_timeout
from ._limits import Limits, validate_limits
from ._proxy import ProxyPolicy, proxy_dispatch, validate_proxy_policy
from ._shutdown import listener_serving, validate_grace_timeout, wait_for_grace
from ._websocket import run_websocket

_STREAM_CHUNK = 64 * 1024


class _HTTPDrainError(RuntimeError):
    """Application tasks are still alive; shutdown may be retried."""


class Server:
    """Serve ASGI applications on one asyncio loop and a loopback listener."""

    _websockets = True
    _http_duplex = True
    _defer_abandoned_receive = True

    def __init__(self, app, *, host=_UNSET, port=_UNSET, max_tasks=16,
                 lifespan="auto", lifespan_timeout=10.0, limits=None, listener=None,
                 graceful_shutdown_timeout=0, proxy_policy=None):
        if not callable(app):
            raise TypeError("app must be callable")
        if lifespan not in ("auto", "on", "off"):
            raise ValueError("lifespan must be auto, on or off")
        self._proxy_policy = validate_proxy_policy(proxy_policy)
        self._limits = validate_limits(limits)
        self._graceful_shutdown_timeout = validate_grace_timeout(graceful_shutdown_timeout)
        self._grace_deadline = None
        self.lifespan = lifespan
        self.lifespan_timeout = validate_timeout(lifespan_timeout)
        self.app = app
        self.host, self.port = resolve_listener(host, port, listener)
        self._listener = listener
        self.max_tasks = max_tasks
        self._loop = None
        self._server = None
        self._tasks = set()
        self._closing = False
        self._lifespan = None
        self._shutdown_task = None
        self._starting = False

    @property
    def graceful_shutdown_timeout(self):
        return self._graceful_shutdown_timeout

    @property
    def limits(self):
        return self._limits

    @property
    def serving(self) -> bool:
        """Observe native listener and admission state, not application health."""
        native = self._server
        inactive = self._starting or self._closing or self._shutdown_task is not None
        return listener_serving(native, inactive)

    @property
    def admission(self) -> AdmissionSnapshot:
        """Return a read-only snapshot of local application admission."""
        native = self._server
        if native is None:
            raise RuntimeError("server not started")
        return native.admission

    @property
    def address(self):
        if self._server is None:
            raise RuntimeError("server not started")
        return self._server.address

    async def start(self):
        if self._loop is not None:
            raise RuntimeError("server cannot be started twice")
        self._loop = asyncio.get_running_loop()
        self._starting = True
        try:
            await self._start_lifespan()
            # Direct bind avoids orphaning native startup on cancellation.
            self._server = _native.start_native(proxy_dispatch(self._proxy_policy, self._submit), self.host, self.port, self.max_tasks, self._websockets, self._http_duplex, self.limits, self._listener)
        except BaseException:
            if self._lifespan is not None:
                lifecycle, self._lifespan = self._lifespan, None
                with contextlib.suppress(Exception):
                    await lifecycle.stop()
            raise
        finally:
            self._starting = False
        if self._lifespan is not None:
            self._lifespan.task.add_done_callback(self._lifespan_exited)
        return self

    async def _start_lifespan(self):
        if self.lifespan != "off":
            lifecycle = Lifespan(self.app, self.lifespan, self.lifespan_timeout)
            if await lifecycle.start():
                self._lifespan = lifecycle

    def _lifespan_exited(self, _task):
        # Loss of lifespan ownership closes admission.
        if not self._closing:
            self._closing = True
            if self._shutdown_task is None:
                self._shutdown_task = self._loop.create_task(self._shutdown())
                self._shutdown_task.add_done_callback(Lifespan._observe)

    def _submit(self, raw_scope, responder):
        """Called on the short-lived scheduling side of the Rust boundary."""
        self._loop.call_soon_threadsafe(self._schedule, raw_scope, responder)

    def _schedule(self, raw_scope, responder):
        if self._closing or responder.closed:
            return
        disconnected = asyncio.Event()
        receive_done = self._loop.create_future()
        loop = self._loop

        def mark_disconnected():
            disconnected.set()
            if not receive_done.done():
                receive_done.set_result(None)
        # Registration observes an earlier native disconnect.
        if not responder.register_disconnect(
            lambda: loop.call_soon_threadsafe(mark_disconnected)
        ) or responder.closed:
            return
        if raw_scope.get("type") == "websocket":
            task = self._loop.create_task(self._run_websocket(raw_scope, responder, disconnected))
        else:
            task = self._loop.create_task(self._run(raw_scope, responder, disconnected, receive_done))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    async def _run_websocket(self, raw_scope, responder, disconnected):
        await run_websocket(self, raw_scope, responder, disconnected)

    async def _run(self, raw_scope, responder, disconnected, receive_done):
        if responder.closed:
            responder.release_app()
            return
        scope = dict(raw_scope)
        if self._lifespan is not None:
            scope["state"] = self._lifespan.state.copy()
        # raw_path is asserted only for origin-form targets.
        raw_path = scope.pop("raw_path")
        scope.update({
            "type": "http",
            "asgi": {"version": "3.0", "spec_version": "2.3"},
            "path": unquote_to_bytes(raw_path).decode("utf-8", "replace"),
            "root_path": "",
            "extensions": {"http.response.pathsend": {}},
        })
        if raw_path.startswith(b"/"):
            scope["raw_path"] = raw_path
        if responder.trailer_capable:
            scope["extensions"]["http.response.trailers"] = {}
        # Keep one demand and preserve its result across interrupted receives.
        request_delivered = False
        pending_read = None
        receive_lock = asyncio.Lock()
        started = False
        ended = False
        status = None
        headers = None
        data = bytearray()
        head_length = 0
        streaming = False
        body_started = False
        body_done = False
        trailers_selected = False
        trailer_headers = []
        trailer_bytes = 0
        file_task = None
        send_lock = asyncio.Lock()

        async def receive():
            nonlocal request_delivered, pending_read
            async with receive_lock:
                if ended or responder.closed or receive_done.done():
                    return {"type": "http.disconnect"}
                if request_delivered:
                    await asyncio.shield(receive_done)
                    return {"type": "http.disconnect"}
                if pending_read is None:
                    future = self._loop.create_future()

                    def settle(kind, data):
                        if not future.done():
                            future.set_result((kind, data))

                    def notify(kind, data):
                        self._loop.call_soon_threadsafe(settle, kind, data)

                    if not responder.request_read(notify):
                        if self._defer_abandoned_receive:
                            await asyncio.shield(receive_done)
                        return {"type": "http.disconnect"}
                    pending_read = future
                # Neither request-lifetime future is canceled by an interrupted receive.
                await asyncio.wait({pending_read, receive_done}, return_when=asyncio.FIRST_COMPLETED)
                if receive_done.done() or responder.closed:
                    return {"type": "http.disconnect"}
                kind, chunk = pending_read.result()
                pending_read = None
                if kind == "abandoned":
                    # Response commitment may abandon upload without closing the peer.
                    if self._defer_abandoned_receive:
                        await asyncio.shield(receive_done)
                    return {"type": "http.disconnect"}
                if kind == "disconnect":
                    return {"type": "http.disconnect"}
                request_delivered = kind == "eof"
                return {"type": "http.request", "body": chunk, "more_body": not request_delivered}

        async def send(event):
            async with send_lock:
                await send_serial(event)

        async def send_serial(event):
            nonlocal started, ended, status, headers, streaming, body_started, body_done, file_task
            nonlocal trailers_selected, trailer_bytes, head_length
            if responder.closed:
                raise OSError("request no longer active")
            if file_task is not None:
                raise RuntimeError("path send already selected")
            kind = event["type"]
            if kind == "http.response.start" and not started:
                status = event["status"]
                if not isinstance(status, int) or not 200 <= status <= 599:
                    raise ValueError("unsupported response status")
                wants_trailers = bool(event.get("trailers", False))
                if wants_trailers and (not responder.trailer_capable or status in (204, 205, 304)):
                    raise ValueError("response trailers unavailable for this request or status")
                headers = []
                total = 0
                for name, value in event.get("headers", []):
                    if not isinstance(name, bytes) or not isinstance(value, bytes):
                        raise TypeError("headers must be byte pairs")
                    total += len(name) + len(value)
                    if len(headers) >= self.limits.max_response_header_fields or total > self.limits.max_response_header_bytes:
                        raise ValueError("response headers exceed limit")
                    headers.append((name, value))
                trailers_selected = wants_trailers
                started = True
            elif kind == "http.response.body" and started and not ended and not body_done:
                chunk = event.get("body", b"")
                if not isinstance(chunk, bytes):
                    raise TypeError("body must be bytes")
                body_started = True
                more = bool(event.get("more_body", False))
                # HEAD/body-forbidden responses retain buffered completion.
                if not streaming and trailers_selected:
                    responder.start_trailer_stream(status, headers)
                    streaming = True
                elif not streaming and more and scope["method"] != "HEAD" and status not in (204, 205, 304):
                    responder.start_stream(status, headers)
                    streaming = True
                if streaming:
                    for offset in range(0, len(chunk), _STREAM_CHUNK):
                        piece = chunk[offset:offset + _STREAM_CHUNK]
                        while True:
                            ready = asyncio.Event()
                            if responder.closed:
                                raise OSError("request no longer active")
                            if responder.try_chunk(piece, lambda event=ready: self._loop.call_soon_threadsafe(event.set)):
                                break
                            await ready.wait()
                else:
                    buffered_size = head_length if scope["method"] == "HEAD" else len(data)
                    if buffered_size + len(chunk) > self.limits.max_buffered_response_bytes:
                        raise ValueError("response body exceeds limit")
                    if scope["method"] == "HEAD":
                        head_length += bytes.__len__(chunk)
                    else:
                        buffered = chunk
                        if more or data or type(chunk) is not bytes:
                            data.extend(chunk)
                            if not more:
                                buffered = bytes(data)
                if not more:
                    if streaming:
                        responder.finish_stream()
                    elif scope["method"] == "HEAD":
                        declared = [v for n, v in headers if n.lower() == b"content-length"]
                        if len(declared) > 1 or (declared and not declared[0].isdigit()):
                            raise ValueError("invalid HEAD content length")
                        length = int(declared[0]) if declared else head_length
                        responder.complete_head(status, headers, length)
                    else:
                        responder.complete(status, headers, buffered)
                    # Wire completion does not release application ownership.
                    body_done = True
                    if not trailers_selected:
                        ended = True
                        if not receive_done.done():
                            receive_done.set_result(None)
            elif kind == "http.response.trailers" and trailers_selected and body_done and not ended:
                for name, value in event["headers"]:
                    if not isinstance(name, bytes) or not isinstance(value, bytes):
                        raise TypeError("trailers must be byte pairs")
                    trailer_bytes += len(name) + len(value)
                    if len(trailer_headers) >= 32 or trailer_bytes > 8192:
                        raise ValueError("response trailers exceed limit")
                    trailer_headers.append((name, value))
                if not event.get("more_trailers", False):
                    responder.finish_trailers(trailer_headers)
                    ended = True
                    if not receive_done.done():
                        receive_done.set_result(None)
            elif kind == "http.response.pathsend" and started and not ended and not body_started:
                if trailers_selected:
                    raise RuntimeError("path send does not support response trailers")
                path = event["path"]
                if not isinstance(path, str) or "\0" in path or not Path(path).is_absolute():
                    raise ValueError("path send requires an absolute file path")
                declared = [v for n, v in headers if n.lower() == b"content-length"]
                if len(declared) > 1 or (declared and not declared[0].isdigit()):
                    raise ValueError("invalid file content length")
                length = int(declared[0]) if declared else None
                if length is not None and length > 2**64 - 1:
                    raise ValueError("invalid file content length")
                file_task = asyncio.create_task(asyncio.to_thread(
                    responder.complete_file, status, headers, path, None, None, length
                ))
                interrupted = False
                while not file_task.done():
                    try:
                        await asyncio.wait({file_task})
                    except asyncio.CancelledError:
                        interrupted = True
                if file_task.cancelled():
                    raise asyncio.CancelledError
                try:
                    file_task.result()
                    ended = True
                    if not receive_done.done():
                        receive_done.set_result(None)
                finally:
                    if interrupted:
                        raise asyncio.CancelledError
            else:
                raise RuntimeError("unsupported or out-of-order ASGI event")

        async def invoke():
            await self.app(scope, receive, send)

        app_task = asyncio.create_task(invoke())
        disconnect = asyncio.create_task(disconnected.wait())
        try:
            done, _ = await asyncio.wait(
                {app_task, disconnect}, return_when=asyncio.FIRST_COMPLETED
            )
            if app_task not in done:
                return
            await app_task
            if not started or not ended:
                raise RuntimeError("application returned without a complete response")
        except asyncio.CancelledError:
            raise
        except Exception:
            # Sanitize application failures.
            if not ended:
                with contextlib.suppress(RuntimeError):
                    responder.fail()
        finally:
            for task in (app_task, disconnect):
                if not task.done():
                    task.cancel()
            # Repeated cancellation cannot abandon cleanup or native ownership.
            owned = [app_task, disconnect]
            if file_task is not None:
                owned.append(file_task)
            cleanup = asyncio.gather(*owned, return_exceptions=True)
            interrupted = False
            while not cleanup.done():
                try:
                    await asyncio.shield(cleanup)
                except asyncio.CancelledError:
                    interrupted = True
            if pending_read is not None and not pending_read.done():
                pending_read.cancel()
            if not receive_done.done():
                receive_done.set_result(None)
            responder.release_app()
            if interrupted:
                raise asyncio.CancelledError

    async def shutdown(self):
        if self._loop is None:
            return
        if asyncio.get_running_loop() is not self._loop:
            raise RuntimeError("shutdown must use the startup loop")
        if self._starting:
            raise RuntimeError("startup in progress; cancel start first")
        # Shield shared cleanup; retry after an incomplete drain.
        if self._shutdown_task is None or (
            self._shutdown_task.done() and (
                self._lifespan is not None or any(not task.done() for task in self._tasks)
                or (not self._shutdown_task.cancelled()
                    and isinstance(self._shutdown_task.exception(), _HTTPDrainError))
            )
        ):
            if not self._closing and self._server is not None and self.graceful_shutdown_timeout:
                self._server.seal_admission()
                self._grace_deadline = self._loop.time() + self.graceful_shutdown_timeout
            else:
                self._closing = True
            self._shutdown_task = self._loop.create_task(self._shutdown())
            self._shutdown_task.add_done_callback(Lifespan._observe)
        await asyncio.shield(self._shutdown_task)

    async def _shutdown(self):
        # Drain native connections and HTTP tasks before lifespan shutdown.
        try:
            if self._server is not None:
                if self._grace_deadline is not None:
                    await wait_for_grace(self._server, self._grace_deadline, lambda: self._closing)
                self._closing = True
                await asyncio.to_thread(self._server.shutdown)
        finally:
            self._server = None
            tasks = list(self._tasks)
            for task in tasks:
                if not task.cancelling():
                    task.cancel()
            if tasks:
                _, pending = await asyncio.wait(tasks, timeout=3)
                if pending:
                    # HTTP tasks may still reference lifespan state.
                    raise _HTTPDrainError("HTTP application tasks did not drain")
            if self._lifespan is not None:
                lifecycle, self._lifespan = self._lifespan, None
                await lifecycle.stop()

    async def __aenter__(self):
        return await self.start()

    async def __aexit__(self, exc_type, exc, tb):
        await self.shutdown()


from ._threaded import ThreadedServer

from ._wsgi import WSGIServer

from .rsgi import RSGIServer
