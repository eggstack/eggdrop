"""Per-listener resource limits, exercised on installed native transports."""
import asyncio
from dataclasses import FrozenInstanceError, asdict
import struct
import threading
from types import SimpleNamespace
import unittest

from eggdrop import AdmissionSnapshot, Limits, RSGIServer, Server, ThreadedServer, WSGIServer, _native
from eggdrop.rsgi import ProtocolError
from test_streaming import GET, assert_pending_write_stalled, assert_stalled, small_receive_window
from test_websocket import HANDSHAKE, connect, frame, read_frame
from test_wire import request


def post(body, *, chunked=False):
    head = GET.replace(b"GET", b"POST").removesuffix(b"\r\n")
    if chunked:
        return (head + b"Transfer-Encoding: chunked\r\n\r\n" +
                f"{len(body):x}\r\n".encode() + body + b"\r\n0\r\n\r\n")
    return head + f"Content-Length: {len(body)}\r\n\r\n".encode() + body


def status(wire):
    return int(wire.split(b" ", 2)[1])


def response(path, data):
    if path == "/count":
        return [(b"x-one", b"1"), (b"x-two", b"2"), (b"x-three", b"3")], b"reject"
    if path == "/header-bytes":
        return [(b"x-long", b"x" * 65)], b"reject"
    if path == "/large":
        return [], b"b" * 257
    return [], data or b"ok"


def servers(limits, *, started=None, release=None):
    async def asgi(scope, receive, send):
        data = bytearray()
        while True:
            event = await receive()
            if event["type"] != "http.request":
                return
            data.extend(event["body"])
            if not event["more_body"]:
                break
        if scope["path"] == "/wait":
            started.set()
            await asyncio.to_thread(release.wait, 8)
        headers, body = response(scope["path"], bytes(data))
        await send({"type": "http.response.start", "status": 200, "headers": headers})
        await send({"type": "http.response.body", "body": body})

    async def rsgi(scope, protocol):
        data = await protocol()
        if scope.path == "/wait":
            started.set()
            await asyncio.to_thread(release.wait, 8)
        headers, body = response(scope.path, data)
        protocol.response_bytes(200, [(n.decode(), v.decode()) for n, v in headers], body)

    def wsgi(env, start):
        data = env["wsgi.input"].read()
        if env["PATH_INFO"] == "/wait":
            started.set()
            release.wait(8)
        headers, body = response(env["PATH_INFO"], data)
        start("200 OK", [(n.decode(), v.decode()) for n, v in headers])
        return [body]

    return (
        Server(asgi, lifespan="off", port=0, limits=limits),
        ThreadedServer(asgi, lifespan="off", port=0, limits=limits),
        RSGIServer(rsgi, port=0, limits=limits),
        WSGIServer(wsgi, port=0, limits=limits),
    )


class LimitValidation(unittest.TestCase):
    def test_defaults_and_validation(self):
        defaults = Limits()
        self.assertEqual(asdict(defaults), {
            "max_connections": 64, "max_request_body_bytes": 1048576,
            "max_request_header_fields": 100, "max_request_header_bytes": 32768,
            "max_buffered_response_bytes": 1048576, "max_response_header_fields": 100,
            "max_response_header_bytes": 32768, "max_websocket_message_bytes": 1048576,
            "header_read_timeout": 10.0, "body_read_timeout": 30.0,
            "handler_timeout": 10.0, "response_write_timeout": 10.0,
        })
        for name, value in asdict(defaults).items():
            for bad in (0, -1, True, "1", float("nan"), float("inf"), 10**100):
                with self.subTest(name=name, value=bad), self.assertRaises(ValueError):
                    Limits(**{name: bad})
            if type(value) is int:
                with self.assertRaises(ValueError):
                    Limits(**{name: 1.5})
        with self.assertRaises(FrozenInstanceError):
            defaults.max_connections = 1
        for server in servers(defaults):
            self.assertIs(server.limits, defaults)
            with self.assertRaises(AttributeError):
                server.limits = Limits(max_connections=1)

    def test_native_rejects_forged_configuration_before_bind(self):
        forged = asdict(Limits())
        for name, bad in (("max_connections", 257), ("max_request_body_bytes", 0),
                          ("max_request_header_bytes", 1023), ("max_websocket_message_bytes", 127),
                          ("handler_timeout", float("nan")), ("response_write_timeout", 0.0)):
            with self.subTest(name=name), self.assertRaises(ValueError):
                _native.start_native(lambda *_: None, "127.0.0.1", 0, 1,
                                     limits=SimpleNamespace(**(forged | {name: bad})))
        with self.assertRaises(TypeError):
            Server(lambda *_: None, limits={})


class LimitWire(unittest.IsolatedAsyncioTestCase):
    async def test_request_body_and_response_header_budget_all_adapters(self):
        limits = Limits(max_request_body_bytes=256, max_response_header_fields=2,
                        max_response_header_bytes=64, max_buffered_response_bytes=256)
        for server in servers(limits):
            with self.subTest(adapter=type(server).__name__):
                async with server:
                    wire = await request(server.address, post(b"a" * 256))
                    self.assertEqual(status(wire), 200)
                    self.assertIn(b"a" * 256, wire)
                    for chunked in (False, True):
                        wire = await request(server.address, post(b"a" * 257, chunked=chunked))
                        self.assertEqual(status(wire), 413)
                    for path in (b"/count", b"/header-bytes"):
                        wire = await request(server.address, GET.replace(b"/ ", path + b" "))
                        self.assertEqual(status(wire), 500)
                        self.assertNotIn(b"reject", wire)
                    wire = await request(server.address, GET.replace(b"/ ", b"/large "))
                    # WSGI uses bounded streaming, not a buffered final body.
                    self.assertEqual(status(wire), 200 if isinstance(server, WSGIServer) else 500)
                    self.assertEqual(status(await request(server.address, GET)), 200)

    async def test_request_header_field_and_bytes_all_adapters(self):
        limits = Limits(max_request_header_fields=4, max_request_header_bytes=1024)
        for server in servers(limits):
            with self.subTest(adapter=type(server).__name__):
                async with server:
                    self.assertEqual(status(await request(server.address, GET)), 200)
                    for headers in (b"x-a: 1\r\nx-b: 2\r\nx-c: 3\r\n",
                                    b"x-big: " + b"x" * 1024 + b"\r\n"):
                        wire = await request(server.address, GET[:-2] + headers + b"\r\n")
                        self.assertEqual(status(wire), 431)
                    self.assertEqual(status(await request(server.address, GET)), 200)

    async def test_connection_admission_all_adapters(self):
        started, release = threading.Event(), threading.Event()
        for server in servers(Limits(max_connections=1), started=started, release=release):
            with self.subTest(adapter=type(server).__name__):
                started.clear()
                release.clear()
                with self.assertRaises(RuntimeError):
                    _ = server.admission
                async with server:
                    initial = server.admission
                    self.assertIsInstance(initial, AdmissionSnapshot)
                    self.assertEqual((initial.capacity, initial.available, initial.owned),
                                     (server.max_tasks, server.max_tasks, 0))
                    self.assertEqual((initial.http_admitted, initial.http_rejected,
                                      initial.websocket_admitted, initial.websocket_rejected), (0, 0, 0, 0))
                    with self.assertRaises(AttributeError):
                        initial.available = 0
                    first = asyncio.create_task(request(server.address, GET.replace(b"/ ", b"/wait ")))
                    try:
                        self.assertTrue(await asyncio.to_thread(started.wait, 3))
                        held = server.admission
                        self.assertEqual((held.available, held.owned, held.http_admitted),
                                         (server.max_tasks - 1, 1, 1))
                        try:
                            second = await asyncio.wait_for(request(server.address, GET), 3)
                            self.assertEqual(second, b"")
                        except (ConnectionResetError, BrokenPipeError):
                            pass
                        self.assertFalse(first.done())
                        blocked = server.admission
                        self.assertEqual((blocked.owned, blocked.http_admitted, blocked.http_rejected),
                                         (1, 1, 0))
                        self.assertEqual((initial.owned, initial.http_admitted), (0, 0))
                    finally:
                        release.set()
                        self.assertEqual(status(await first), 200)
                    async with asyncio.timeout(3):
                        while True:
                            try:
                                wire = await request(server.address, GET)
                            except (ConnectionResetError, BrokenPipeError):
                                wire = b""
                            if wire:
                                self.assertEqual(status(wire), 200)
                                break
                            await asyncio.sleep(0.02)
                    async with asyncio.timeout(3):
                        while server.admission.owned:
                            await asyncio.sleep(0.01)
                    recovered = server.admission
                    self.assertEqual((recovered.available, recovered.owned, recovered.http_admitted),
                                     (server.max_tasks, 0, 2))
                    self.assertEqual((recovered.http_rejected, recovered.websocket_admitted,
                                      recovered.websocket_rejected), (0, 0, 0))
                with self.assertRaises(RuntimeError):
                    _ = server.admission

    async def test_handler_timeout_all_adapters(self):
        started, release = threading.Event(), threading.Event()
        for server in servers(Limits(handler_timeout=0.75), started=started, release=release):
            with self.subTest(adapter=type(server).__name__):
                started.clear()
                release.clear()
                async with server:
                    task = asyncio.create_task(request(server.address, GET.replace(b"/ ", b"/wait ")))
                    try:
                        self.assertTrue(await asyncio.to_thread(started.wait, 3))
                        wire = await asyncio.wait_for(task, 3)
                        self.assertEqual(status(wire), 504)
                    finally:
                        release.set()
                        await asyncio.gather(task, return_exceptions=True)
                    self.assertEqual(status(await request(server.address, GET)), 200)

    async def test_header_and_body_deadlines(self):
        for server in servers(Limits(header_read_timeout=0.75, body_read_timeout=0.75,
                                     handler_timeout=4)):
            with self.subTest(adapter=type(server).__name__):
                async with server:
                    for wire, expected in ((b"GET / HTTP/1.1\r\nHost:", None),
                                           (b"POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 10\r\nConnection: close\r\n\r\na", 504)):
                        r, w = await asyncio.open_connection(*server.address)
                        try:
                            w.write(wire)
                            await w.drain()
                            try:
                                result = await asyncio.wait_for(r.read(), 3)
                            except ConnectionResetError:
                                if expected is not None:
                                    raise
                                result = b""
                            if expected is None:
                                self.assertEqual(result, b"")
                            else:
                                self.assertEqual(status(result), expected)
                        finally:
                            w.close()
                            await w.wait_closed()
                    self.assertEqual(status(await request(server.address, GET)), 200)

    async def test_websocket_inbound_and_outbound_limits(self):
        async def asgi(scope, receive, send):
            await receive()
            await send({"type": "websocket.accept"})
            with self.assertRaises(ValueError):
                await send({"type": "websocket.send", "bytes": b"x" * 257})
            await send({"type": "websocket.send", "bytes": b"x" * 256})
            while (event := await receive())["type"] != "websocket.disconnect":
                await send({"type": "websocket.send", "bytes": event["bytes"]})

        async def rsgi(scope, protocol):
            tx = await protocol.accept()
            with self.assertRaises(ProtocolError):
                await tx.send_bytes(b"x" * 257)
            await tx.send_bytes(b"x" * 256)
            while (msg := await tx.receive()).kind != 0:
                await tx.send_bytes(msg.data)

        limits = Limits(max_websocket_message_bytes=256)
        for server in (Server(asgi, lifespan="off", limits=limits, port=0),
                       ThreadedServer(asgi, lifespan="off", limits=limits, port=0),
                       RSGIServer(rsgi, limits=limits, port=0)):
            with self.subTest(adapter=type(server).__name__):
                async with server:
                    for oversized in (frame(2, b"x" * 257),
                                      frame(2, b"x" * 128, fin=False) + frame(0, b"x" * 129)):
                        r, w, head = await connect(server.address)
                        try:
                            self.assertEqual(status(head), 101)
                            self.assertEqual(await read_frame(r), (2, b"x" * 256))
                            w.write(frame(2, b"y" * 256))
                            await w.drain()
                            self.assertEqual(await read_frame(r), (2, b"y" * 256))
                            w.write(oversized)
                            await w.drain()
                            opcode, payload = await read_frame(r)
                            self.assertEqual(opcode, 8)
                            self.assertEqual(struct.unpack("!H", payload[:2])[0], 1009)
                        finally:
                            w.close()
                            await w.wait_closed()

    async def test_response_write_deadline_http(self):
        entered, finished = asyncio.Event(), asyncio.Event()
        count = 0
        total = 1024
        payload = b"x" * (64 * 1024)

        async def app(scope, receive, send):
            nonlocal count
            if scope["path"] != "/slow":
                await send({"type": "http.response.start", "status": 200})
                await send({"type": "http.response.body", "body": b"ok"})
                return
            try:
                await send({"type": "http.response.start", "status": 200})
                entered.set()
                for _ in range(total):
                    await send({"type": "http.response.body", "body": payload, "more_body": True})
                    count += 1
                await send({"type": "http.response.body"})
            finally:
                finished.set()

        async with Server(app, lifespan="off", port=0, limits=Limits(response_write_timeout=2.0)) as s:
            r, w = await small_receive_window(s.address)
            try:
                w.write(GET.replace(b"/ ", b"/slow "))
                await w.drain()
                self.assertEqual(status(await asyncio.wait_for(r.readuntil(b"\r\n\r\n"), 3)), 200)
                await asyncio.wait_for(entered.wait(), 3)
                await assert_stalled(self, lambda: count, total, finished.is_set)
                await asyncio.wait_for(finished.wait(), 5)
                self.assertLess(count, total)
                self.assertEqual(status(await request(s.address, GET)), 200)
            finally:
                w.close()
                await w.wait_closed()

    async def test_websocket_write_deadline(self):
        limits = Limits(response_write_timeout=2.0)
        started, finished = threading.Event(), threading.Event()
        lock = threading.Lock()
        completed, pending = 0, None
        total = 128
        payload = b"x" * (512 * 1024)

        def sample():
            with lock:
                return completed, pending

        async def produce(send):
            nonlocal completed, pending
            try:
                for attempt in range(1, total + 1):
                    try:
                        async with asyncio.TaskGroup() as group:
                            write = group.create_task(send())
                            await asyncio.sleep(0)
                            if not write.done():
                                with lock:
                                    pending = attempt
                                started.set()
                            await write
                    except BaseException:
                        with lock:
                            pending = None
                        raise
                    else:
                        with lock:
                            completed += 1
                            pending = None
            finally:
                finished.set()

        async def asgi(scope, receive, send):
            await receive()
            await send({"type": "websocket.accept"})
            await receive()
            await produce(lambda: send({"type": "websocket.send", "bytes": payload}))

        async def rsgi(scope, protocol):
            tx = await protocol.accept()
            await tx.receive()
            await produce(lambda: tx.send_bytes(payload))

        for server in (Server(asgi, lifespan="off", limits=limits, port=0),
                       RSGIServer(rsgi, limits=limits, port=0)):
            with self.subTest(adapter=type(server).__name__):
                started.clear()
                finished.clear()
                with lock:
                    completed, pending = 0, None
                async with server:
                    r, w = await small_receive_window(server.address)
                    try:
                        w.write(HANDSHAKE)
                        await w.drain()
                        self.assertEqual(status(await asyncio.wait_for(r.readuntil(b"\r\n\r\n"), 3)), 101)
                        w.write(frame(1, b"go"))
                        await w.drain()
                        self.assertTrue(await asyncio.to_thread(started.wait, 3))
                        stalled = await assert_pending_write_stalled(self, sample, total, finished.is_set)
                        self.assertEqual(stalled[1], stalled[0] + 1)
                        self.assertTrue(await asyncio.to_thread(finished.wait, 5))
                        count, active = sample()
                        self.assertLess(count, total)
                        self.assertIsNone(active)
                    finally:
                        w.close()
                        await w.wait_closed()
