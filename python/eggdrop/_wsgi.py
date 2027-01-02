"""WSGI over the same bounded HTTP bridge as the ASGI server."""
import asyncio
import concurrent.futures
import operator
import re
import sys
import threading
from urllib.parse import unquote_to_bytes
from wsgiref.util import is_hop_by_hop

from . import Server, _STREAM_CHUNK
from ._listener import _UNSET, resolve_listener
from ._limits import validate_limits
from ._proxy import validate_proxy_policy
from ._shutdown import validate_grace_timeout

_TOKEN = re.compile(r"[!#$%&'*+.^_`|~0-9A-Za-z-]+\Z", re.ASCII)
_STATUS = re.compile(r"[2-5][0-9]{2} [^\x00-\x1f\x7f]+\Z", re.ASCII)


class _Bridge:
    """One blocking worker, at most one pending loop operation."""
    def __init__(self, loop):
        self.loop = loop
        self.lock = threading.Lock()
        self.stopped = False
        self.pending = None

    def call(self, action, *args):
        with self.lock:
            if self.stopped:
                raise OSError("request no longer active")
            if self.pending is not None:
                raise RuntimeError("concurrent WSGI I/O is unsupported")
            future = asyncio.run_coroutine_threadsafe(action(*args), self.loop)
            self.pending = future
        try:
            return future.result()
        except concurrent.futures.CancelledError:
            raise OSError("request no longer active") from None
        finally:
            with self.lock:
                self.pending = None

    def stop(self):
        with self.lock:
            self.stopped = True
            if self.pending is not None:
                self.pending.cancel()


class _Input:
    """Binary, demand-driven reader. A failed native body is not EOF."""
    def __init__(self, bridge, receive, length):
        self._bridge = bridge
        self._receive = receive
        self._remaining = length
        self._buffer = bytearray()
        self._eof = False
        self._closed = False

    def _fill(self):
        if self._eof or self._buffer:
            return
        while not self._eof and not self._buffer:
            event = self._bridge.call(self._receive)
            if event["type"] != "http.request":
                raise OSError("request body interrupted")
            chunk = event["body"]
            if self._remaining is not None and len(chunk) > self._remaining:
                raise OSError("request body exceeded declared length")
            self._buffer.extend(chunk)
            self._eof = not event["more_body"]
            if self._eof and self._remaining is not None and len(self._buffer) != self._remaining:
                raise OSError("request body shorter than declared length")

    def _take(self, count):
        result = bytes(self._buffer[:count])
        del self._buffer[:count]
        if self._remaining is not None:
            self._remaining -= len(result)
        return result

    def _size(self, size):
        if self._closed:
            raise ValueError("I/O operation on closed input")
        size = operator.index(size)
        if self._remaining is not None:
            size = self._remaining if size < 0 else min(size, self._remaining)
        return size

    def _read_buffer(self, size):
        size = self._size(size)
        out = bytearray()
        while size < 0 or len(out) < size:
            self._fill()
            if not self._buffer:
                break
            count = len(self._buffer) if size < 0 else min(len(self._buffer), size - len(out))
            out.extend(self._take(count))
        return out

    def read(self, size=-1):
        return bytes(self._read_buffer(size))

    def readline(self, size=-1):
        size = self._size(size)
        out = bytearray()
        while size < 0 or len(out) < size:
            self._fill()
            if not self._buffer:
                break
            count = len(self._buffer) if size < 0 else min(len(self._buffer), size - len(out))
            newline = self._buffer.find(b"\n", 0, count)
            if newline >= 0:
                out.extend(self._take(newline + 1))
                break
            out.extend(self._take(count))
        return bytes(out)

    def readlines(self, hint=-1):
        hint = operator.index(hint)
        lines = []
        total = 0
        for line in self:
            lines.append(line)
            total += len(line)
            if hint > 0 and total >= hint:
                break
        return lines

    def readinto(self, destination):
        view = memoryview(destination).cast("B")
        if view.readonly:
            raise TypeError("readinto requires a writable buffer")
        # Stage until a complete read succeeds, without an extra bytes copy.
        data = self._read_buffer(len(view))
        view[:len(data)] = data
        return len(data)

    def __iter__(self):
        return self

    def __next__(self):
        line = self.readline()
        if not line:
            raise StopIteration
        return line

    def close(self):
        self._closed = True
        self._buffer.clear()


def _environ(scope, bridge, receive, multithread):
    headers = {}
    for name, value in scope["headers"]:
        headers.setdefault(name.lower(), []).append(value)
    length = None
    if b"content-length" in headers:
        values = headers.pop(b"content-length")
        if len(values) != 1 or not values[0].isdigit():
            raise ValueError("invalid WSGI content length")
        length = int(values[0])
    content_type = headers.pop(b"content-type", [])
    host, port = scope["server"]
    env = {
        "REQUEST_METHOD": scope["method"],
        "SCRIPT_NAME": "",
        "PATH_INFO": unquote_to_bytes(scope.get("raw_path", scope["path"].encode("utf-8"))).decode("latin-1"),
        "QUERY_STRING": scope["query_string"].decode("latin-1"),
        "SERVER_NAME": host,
        "SERVER_PORT": str(port),
        "SERVER_PROTOCOL": "HTTP/" + scope["http_version"],
        "wsgi.version": (1, 0),
        "wsgi.url_scheme": scope["scheme"],
        "wsgi.input": _Input(bridge, receive, length),
        "wsgi.errors": sys.stderr,
        "wsgi.multithread": multithread,
        "wsgi.multiprocess": False,
        "wsgi.run_once": False,
        # Canonical body failures are interruptions, not EOF.
        "wsgi.input_terminated": True,
    }
    if scope["client"] is not None:
        env["REMOTE_ADDR"] = scope["client"][0]
        env["REMOTE_PORT"] = str(scope["client"][1])
    if length is not None:
        env["CONTENT_LENGTH"] = str(length)
    if content_type:
        env["CONTENT_TYPE"] = b",".join(content_type).decode("latin-1")
    for name, values in headers.items():
        key = "HTTP_" + name.decode("ascii").upper().replace("-", "_")
        # Prevent httpoxy.
        if key == "HTTP_PROXY":
            continue
        separator = b"; " if name == b"cookie" else b","
        env[key] = separator.join(values).decode("latin-1")
    return env


class _Response:
    def __init__(self, bridge, send, method, limits):
        self.limits = limits
        self.method = method
        self.bridge = bridge
        self.send = send
        self.status = None
        self.headers = None
        self.committed = False
        self.length = None
        self.sent = 0

    def start_response(self, status, response_headers, exc_info=None):
        try:
            if exc_info is not None and self.committed:
                raise exc_info[1].with_traceback(exc_info[2])
            if self.status is not None and exc_info is None:
                raise AssertionError("start_response called twice without exc_info")
            if not isinstance(status, str) or not _STATUS.fullmatch(status):
                raise ValueError("invalid WSGI status")
            status.encode("latin-1")
            headers = []
            total = 0
            known_length = None
            for name, value in response_headers:
                if not isinstance(name, str) or not _TOKEN.fullmatch(name):
                    raise ValueError("invalid WSGI header name")
                if is_hop_by_hop(name):
                    raise ValueError("hop-by-hop headers are runtime-owned")
                if not isinstance(value, str) or any(ord(ch) < 32 or ord(ch) == 127 for ch in value):
                    raise ValueError("invalid WSGI header value")
                if name.lower() == "content-length":
                    if known_length is not None or not value.isascii() or not value.isdigit() or int(value) > 2**64 - 1:
                        raise ValueError("invalid WSGI content length")
                    known_length = int(value)
                pair = (name.lower().encode("ascii"), value.encode("latin-1"))
                total += len(pair[0]) + len(pair[1])
                if len(headers) >= self.limits.max_response_header_fields or total > self.limits.max_response_header_bytes:
                    raise ValueError("response headers exceed limit")
                headers.append(pair)
            self.status, self.headers = int(status[:3]), headers
            self.length = known_length
            return self.write
        finally:
            # Avoid retaining the application traceback.
            exc_info = None

    def _start(self):
        if self.status is None:
            raise RuntimeError("application has not called start_response")
        if not self.committed:
            self.bridge.call(self.send, {"type": "http.response.start", "status": self.status,
                                         "headers": self.headers})
            # The accepted start cannot be replaced on the shared bridge.
            self.committed = True

    def _body_length_applies(self):
        return self.method != "HEAD" and self.status not in (204, 205, 304)

    def write(self, chunk):
        if not isinstance(chunk, bytes):
            raise TypeError("WSGI body must be bytes")
        if self._body_length_applies() and self.length is not None and self.sent + len(chunk) > self.length:
            raise ValueError("WSGI response exceeds declared length")
        self._start()
        # Empty write commits; empty iteration yields do not.
        for offset in range(0, max(1, len(chunk)), _STREAM_CHUNK):
            self.bridge.call(self.send, {"type": "http.response.body",
                                         "body": chunk[offset:offset + _STREAM_CHUNK],
                                         "more_body": True})
        self.sent += len(chunk)

    def finish(self):
        if self._body_length_applies() and self.length is not None and self.sent != self.length:
            raise ValueError("WSGI response shorter than declared length")
        self._start()
        self.bridge.call(self.send, {"type": "http.response.body", "body": b"", "more_body": False})


class WSGIServer(Server):
    """One HTTP owner loop with an explicitly bounded blocking WSGI lane.

    Each native admission slot owns exactly one worker until the callable,
    iterable and close() have returned. No detached application worker is
    permitted on disconnect or timeout. Uncooperative code requires process
    isolation for force-stop; shutdown reports the inherited bounded error.
    """
    _websockets = False
    _http_duplex = False
    _defer_abandoned_receive = False

    def __init__(self, app, *, host=_UNSET, port=_UNSET, workers=8, limits=None, listener=None,
                 graceful_shutdown_timeout=0, proxy_policy=None):
        if not callable(app):
            raise TypeError("app must be callable")
        if type(workers) is not int or not 1 <= workers <= 32:
            raise ValueError("workers must be an integer in 1..32")
        proxy_policy = validate_proxy_policy(proxy_policy)
        limits = validate_limits(limits)
        graceful_shutdown_timeout = validate_grace_timeout(graceful_shutdown_timeout)
        resolve_listener(host, port, listener)
        self.wsgi_app = app
        self.workers = workers
        self._executor = concurrent.futures.ThreadPoolExecutor(
            max_workers=workers, thread_name_prefix="eggdrop-wsgi"
        )
        super().__init__(self._invoke_wsgi, host=host, port=port, max_tasks=workers, lifespan="off", limits=limits, listener=listener, graceful_shutdown_timeout=graceful_shutdown_timeout, proxy_policy=proxy_policy)

    async def start(self):
        try:
            return await super().start()
        except BaseException:
            # Preserve a live executor on duplicate start.
            if self._server is None and not self._tasks:
                self._executor.shutdown(wait=False, cancel_futures=True)
            raise

    async def _shutdown(self):
        await super()._shutdown()
        # Only close the lane after application drain.
        self._executor.shutdown(wait=False, cancel_futures=True)

    def _execute(self, scope, bridge, receive, send):
        try:
            env = _environ(scope, bridge, receive, self.workers > 1)
            response = _Response(bridge, send, scope["method"], self.limits)
            iterable = self.wsgi_app(env, response.start_response)
            try:
                for chunk in iterable:
                    if not isinstance(chunk, bytes):
                        raise TypeError("WSGI body must be bytes")
                    if chunk:
                        response.write(chunk)
                response.finish()
            finally:
                close = getattr(iterable, "close", None)
                if close is not None:
                    close()
        except BaseException as error:
            if isinstance(error, Exception):
                raise
            # Contain worker aborts before awaiting them on the owner loop.
            raise RuntimeError("WSGI application aborted") from None

    async def _invoke_wsgi(self, scope, receive, send):
        loop = asyncio.get_running_loop()
        bridge = _Bridge(loop)
        # Native admission is capped to the worker count.
        work = loop.run_in_executor(self._executor, self._execute, scope, bridge, receive, send)
        try:
            await asyncio.shield(work)
        except asyncio.CancelledError:
            bridge.stop()
            # Keep native ownership until the worker and iterable close return.
            while not work.done():
                try:
                    await asyncio.shield(work)
                except asyncio.CancelledError:
                    continue
                except Exception:
                    break
            if work.done() and not work.cancelled():
                work.exception()
            raise
        finally:
            bridge.stop()
