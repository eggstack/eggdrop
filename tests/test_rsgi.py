"""RSGI 1.6 wire, real reference, ownership, lifecycle and parallelism tests."""
import asyncio
import json
import os
import socket
import sys
import sysconfig
import tempfile
from pathlib import Path
import threading
import time
import unittest
from contextlib import asynccontextmanager

from eggdrop import RSGIServer
from eggdrop.rsgi import ProtocolError, ProtocolClosed
from test_examples import decode
from test_streaming import read_chunk, small_receive_window, assert_stalled
from test_wire import request

GET = b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"


def post(body, chunked=False, path=b"/"):
    prefix = b"POST " + path + b" HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n"
    if chunked:
        chunks = (body[:70000], body[70000:]) if len(body) > 70000 else (body,)
        return prefix + b"Transfer-Encoding: chunked\r\n\r\n" + b"".join(
            f"{len(chunk):x}\r\n".encode() + chunk + b"\r\n"
            for chunk in chunks if chunk
        ) + b"0\r\n\r\n"
    return prefix + b"Content-Length: " + str(len(body)).encode() + b"\r\n\r\n" + body


async def portable_app(scope, protocol):
    if scope.path == "/echo":
        protocol.response_bytes(200, [("content-type", "application/octet-stream")], await protocol())
        return
    if scope.path == "/iter":
        body = bytearray()
        async for chunk in protocol:
            body.extend(chunk)
        protocol.response_bytes(200, [("content-type", "application/octet-stream")], bytes(body))
        return
    if scope.path == "/stream":
        stream = protocol.response_stream(200, [("content-type", "text/plain")])
        await stream.send_str("one")
        await stream.send_bytes(b"two")
        return
    record = {
        "proto": scope.proto, "version": scope.rsgi_version, "http": scope.http_version,
        "scheme": scope.scheme, "method": scope.method, "path": scope.path,
        "query": scope.query_string, "authority": scope.authority,
        "duplicate": scope.headers.get_all("x-repeat"), "first": scope.headers["x-repeat"],
    }
    protocol.response_bytes(200, [("content-type", "application/json"),
                                  ("set-cookie", "a=1"), ("set-cookie", "b=2")],
                            json.dumps(record).encode())


@asynccontextmanager
async def reference_server(app, *, websockets=False):
    from granian.server.embed import Server
    from granian.constants import Interfaces, HTTPModes

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as reservation:
        reservation.bind(("127.0.0.1", 0))
        port = reservation.getsockname()[1]
    server = Server(app, address="127.0.0.1", port=port, interface=Interfaces.RSGI,
                    http=HTTPModes.http1, websockets=websockets, log_enabled=False)
    task = asyncio.create_task(server.serve())
    try:
        async with asyncio.timeout(10):
            while True:
                if task.done():
                    await task
                    raise RuntimeError("reference server stopped before readiness")
                try:
                    reader, writer = await asyncio.open_connection("127.0.0.1", port)
                except OSError:
                    await asyncio.sleep(0.05)
                else:
                    writer.close()
                    await writer.wait_closed()
                    break
        yield ("127.0.0.1", port)
    finally:
        if not task.done():
            server.stop()
        await asyncio.wait_for(task, 15)


class RSGITest(unittest.IsolatedAsyncioTestCase):
    async def test_pinned_granian_reference_differential(self):
        from importlib.metadata import version

        self.assertEqual(version("granian"), "2.8.10")
        payload = b"\x00\xff" * 102400
        wires = [
            b"GET /a%20b?q=%2F&x= HTTP/1.1\r\nHost: localhost\r\nX-Repeat: one\r\nX-Repeat: two\r\nConnection: close\r\n\r\n",
            post(payload, path=b"/echo"),
            post(payload, chunked=True, path=b"/iter"),
            GET.replace(b"GET / ", b"GET /stream "),
        ]
        async with reference_server(portable_app) as address:
            expected_wire = [await request(address, wire) for wire in wires]
        async with RSGIServer(portable_app, port=0, workers=2) as server:
            actual_wire = [await request(server.address, wire) for wire in wires]
        expected = [decode(wire) for wire in expected_wire]
        actual = [decode(wire) for wire in actual_wire]
        self.assertEqual(actual, expected)
        for wire in (expected_wire[0], actual_wire[0]):
            self.assertEqual(wire.lower().count(b"set-cookie:"), 2)
        self.assertEqual(actual[1], (200, payload))
        self.assertEqual(actual[2], (200, payload))
        self.assertEqual(actual[3], (200, b"onetwo"))
        self.assertEqual(json.loads(actual[0][1])["version"], "1.6")
        if sysconfig.get_config_var("Py_GIL_DISABLED"):
            self.assertFalse(sys._is_gil_enabled())

    async def test_application_hooks_stopped_loop_and_per_worker_state(self):
        lock = threading.Lock()
        records = []
        class App:
            def __rsgi_init__(self, loop):
                if loop.is_running():
                    raise AssertionError("init loop must be stopped")
                self.owner = threading.get_ident()
                self.loop = loop
                async def ready():
                    return asyncio.get_running_loop() is loop
                if not loop.run_until_complete(ready()):
                    raise AssertionError("wrong loop")
                with lock:
                    records.append(("init", self.owner))
            async def __rsgi__(self, scope, protocol):
                if threading.get_ident() != self.owner or asyncio.get_running_loop() is not self.loop:
                    raise AssertionError("wrong worker")
                protocol.response_str(200, [], str(self.owner))
            def __rsgi_del__(self, loop):
                if loop.is_running() or loop is not self.loop:
                    raise AssertionError("del loop must be stopped")
                async def close():
                    return threading.get_ident()
                if loop.run_until_complete(close()) != self.owner:
                    raise AssertionError("wrong cleanup worker")
                with lock:
                    records.append(("del", self.owner))
        async with RSGIServer(App, app_factory=True, workers=2, port=0) as server:
            responses = await asyncio.gather(*(request(server.address, GET) for _ in range(2)))
            self.assertEqual(len({decode(wire)[1] for wire in responses}), 2)
        init = {thread for kind, thread in records if kind == "init"}
        finished = {thread for kind, thread in records if kind == "del"}
        self.assertEqual(len(init), 2)
        self.assertEqual(init, finished)
        self.assertEqual(len(records), 4)

    async def test_demand_driven_request_iteration_before_write(self):
        loop = asyncio.get_running_loop()
        first = asyncio.Event()
        received = []
        async def app(scope, protocol):
            async for chunk in protocol:
                received.append(chunk)
                loop.call_soon_threadsafe(first.set)
            protocol.response_bytes(200, [], b"".join(received))
        async with RSGIServer(app, port=0) as server:
            reader, writer = await asyncio.open_connection(*server.address)
            try:
                writer.write(b"POST / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: 7\r\n\r\nabc")
                await writer.drain()
                await asyncio.wait_for(first.wait(), 3)
                self.assertEqual(received, [b"abc"])
                writer.write(b"defg")
                await writer.drain()
                self.assertEqual(decode(await asyncio.wait_for(reader.read(), 5)), (200, b"abcdefg"))
            finally:
                writer.close()
                await writer.wait_closed()

    async def test_response_commits_before_app_return_and_admission_retained(self):
        control = asyncio.get_running_loop()
        entered = asyncio.Event()
        release = threading.Event()
        async def app(scope, protocol):
            protocol.response_str(200, [], "done")
            if scope.path == "/hold":
                control.call_soon_threadsafe(entered.set)
                await asyncio.to_thread(release.wait, 5)
        async with RSGIServer(app, port=0, max_tasks=1) as server:
            try:
                response = await request(server.address, GET.replace(b"GET / ", b"GET /hold "))
                self.assertEqual(decode(response), (200, b"done"))
                await asyncio.wait_for(entered.wait(), 3)
                self.assertEqual(decode(await request(server.address, GET))[0], 503)
            finally:
                release.set()
        self.assertTrue(release.is_set())

    async def test_stream_first_chunk_before_return_and_abort(self):
        release = threading.Event()
        async def app(scope, protocol):
            tx = protocol.response_stream(200, [])
            await tx.send_bytes(b"first")
            await asyncio.to_thread(release.wait, 5)
            raise ValueError("SECRET")
        async with RSGIServer(app, port=0) as server:
            reader, writer = await asyncio.open_connection(*server.address)
            try:
                writer.write(GET)
                await writer.drain()
                self.assertIn(b"200", await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 3))
                self.assertEqual(await read_chunk(reader), b"first")
                release.set()
                self.assertEqual(await asyncio.wait_for(reader.read(), 5), b"")
            finally:
                release.set()
                writer.close()
                await writer.wait_closed()

    async def test_disconnection_watcher_and_cleanup(self):
        control = asyncio.get_running_loop()
        entered, notified, cleaned = asyncio.Event(), asyncio.Event(), asyncio.Event()
        async def app(scope, protocol):
            try:
                control.call_soon_threadsafe(entered.set)
                await protocol.client_disconnect()
                control.call_soon_threadsafe(notified.set)
            finally:
                control.call_soon_threadsafe(cleaned.set)
        async with RSGIServer(app, port=0) as server:
            reader, writer = await asyncio.open_connection(*server.address)
            writer.write(GET)
            await writer.drain()
            await asyncio.wait_for(entered.wait(), 3)
            writer.transport.abort()
            await asyncio.wait_for(cleaned.wait(), 5)
            await asyncio.wait_for(notified.wait(), 3)

    async def test_single_consumption_and_single_response(self):
        async def app(scope, protocol):
            self.assertEqual(await protocol(), b"hello")
            with self.assertRaises(ProtocolError):
                protocol()
            protocol.response_bytes(200, [], b"first")
            protocol.response_bytes(201, [], b"second")
            with self.assertRaises(ProtocolError):
                protocol.response_stream(200, [])
        async with RSGIServer(app, port=0) as server:
            self.assertEqual(decode(await request(server.address, post(b"hello"))), (200, b"first"))

    async def test_no_response_is_sanitized_500_and_invalid_headers_rejected(self):
        async def app(scope, protocol):
            if scope.path == "/bad":
                protocol.response_bytes(200, [("X-Bad", "a\r\nb")], b"SECRET")
        async with RSGIServer(app, port=0) as server:
            for path in (b"/", b"/bad"):
                self.assertEqual(decode(await request(server.address, GET.replace(b"GET / ", b"GET " + path + b" "))),
                                 (500, b""))

    async def test_head_and_stream_length_guard(self):
        release = threading.Event()
        async def app(scope, protocol):
            if scope.path == "/underflow":
                tx = protocol.response_stream(200, [("content-length", "7")])
                await tx.send_bytes(b"abc")
                await asyncio.to_thread(release.wait, 5)
                return
            protocol.response_bytes(200, [("content-length", "1099511627776")], b"")
        async with RSGIServer(app, port=0) as server:
            head = await request(server.address, GET.replace(b"GET ", b"HEAD "))
            headers, body = head.split(b"\r\n\r\n", 1)
            self.assertIn(b"content-length: 1099511627776", headers.lower())
            self.assertEqual(body, b"")
            reader, writer = await asyncio.open_connection(*server.address)
            try:
                writer.write(GET.replace(b"GET / ", b"GET /underflow "))
                await writer.drain()
                head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 3)
                self.assertIn(b"content-length: 7", head.lower())
                self.assertEqual(await asyncio.wait_for(reader.readexactly(3), 3), b"abc")
                release.set()
                self.assertEqual(await asyncio.wait_for(reader.read(), 5), b"")
            finally:
                release.set()
                writer.close()
                await writer.wait_closed()

    async def test_slow_reader_backpressure_disconnect_and_recovery(self):
        control = asyncio.get_running_loop()
        entered, cleaned = asyncio.Event(), asyncio.Event()
        lock = threading.Lock()
        sent = 0
        async def app(scope, protocol):
            nonlocal sent
            if scope.path == "/health":
                protocol.response_bytes(200, [], b"ok")
                return
            tx = protocol.response_stream(200, [])
            try:
                for _ in range(512):
                    await tx.send_bytes(b"x" * 65536)
                    with lock:
                        sent += 1
                    control.call_soon_threadsafe(entered.set)
            finally:
                control.call_soon_threadsafe(cleaned.set)
        async with RSGIServer(app, port=0, max_tasks=1) as server:
            reader, writer = await small_receive_window(server.address)
            try:
                writer.transport.pause_reading()
                writer.write(GET)
                await writer.drain()
                await asyncio.wait_for(entered.wait(), 3)
                def sample():
                    with lock:
                        return sent
                await assert_stalled(self, sample, 512, cleaned.is_set)
                self.assertEqual(decode(await request(server.address, GET))[0], 503)
            finally:
                writer.transport.abort()
            await asyncio.wait_for(cleaned.wait(), 5)
            async with asyncio.timeout(4):
                while True:
                    wire = await request(server.address, GET.replace(b"GET / ", b"GET /health "))
                    status, data = decode(wire)
                    if status == 200:
                        self.assertEqual(data, b"ok")
                        break
                    self.assertEqual(status, 503)
                    await asyncio.sleep(0.02)

    async def test_oversized_chunked_body_not_successful_eof(self):
        completed = threading.Event()
        async def app(scope, protocol):
            await protocol()
            completed.set()
            protocol.response_bytes(200, [], b"must not succeed")
        async with RSGIServer(app, port=0) as server:
            payload = b"x" * (1024 * 1024 + 1)
            wire = await request(server.address, post(payload, chunked=True))
            self.assertIn(b"413", wire)
            self.assertNotIn(b"must not succeed", wire)
        self.assertFalse(completed.is_set())

    async def test_partial_start_failure_releases_initialized_worker(self):
        lock = threading.Lock()
        barrier = threading.Barrier(2)
        created = 0
        cleaned = []
        class App:
            def __init__(self):
                nonlocal created
                with lock:
                    self.index = created
                    created += 1
            def __rsgi_init__(self, loop):
                barrier.wait(timeout=4)
                if self.index == 1:
                    raise RuntimeError("fixture failure")
            def __rsgi_del__(self, loop):
                with lock:
                    cleaned.append(self.index)
            async def __rsgi__(self, scope, protocol):
                protocol.response_empty()
        server = RSGIServer(App, port=0, workers=2, app_factory=True)
        with self.assertRaisesRegex(RuntimeError, "RSGI worker failed"):
            await server.start()
        self.assertEqual(cleaned, [0])
        self.assertTrue(all(not worker.thread.is_alive() for worker in server._workers))

    async def test_file_and_exclusive_range_reference_differential(self):
        payload = b"01234567" * (192 * 1024)
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "sample.bin")
            Path(path).write_bytes(payload)
            async def app(scope, protocol):
                if scope.path == "/range":
                    protocol.response_file_range(206, [("content-type", "application/octet-stream"),
                                                       ("content-length", "8")], path, 2, 10)
                else:
                    protocol.response_file(200, [("content-type", "application/octet-stream"),
                                                 ("content-length", str(len(payload)))], path)
            wires = [GET, GET.replace(b"GET / ", b"GET /range ")]
            async with reference_server(app) as address:
                expected = [decode(await request(address, wire)) for wire in wires]
            async with RSGIServer(app, port=0) as server:
                actual = [decode(await request(server.address, wire)) for wire in wires]
                head = await request(server.address, GET.replace(b"GET ", b"HEAD "))
                hdr, body = head.split(b"\r\n\r\n", 1)
                self.assertIn(f"content-length: {len(payload)}".encode(), hdr.lower())
                self.assertEqual(body, b"")
            self.assertEqual(actual, expected)
            self.assertEqual(actual, [(200, payload), (206, payload[2:10])])

    async def test_file_failure_is_sanitized_and_invalid_range_precommit(self):
        with tempfile.TemporaryDirectory() as directory:
            file = str(Path(directory) / "sample")
            Path(file).write_bytes(b"data")
            fifo = str(Path(directory) / "fifo")
            if hasattr(os, "mkfifo"):
                os.mkfifo(fifo)
            async def app(scope, protocol):
                if scope.path == "/missing":
                    protocol.response_file(200, [], str(Path(directory) / "missing"))
                elif scope.path == "/directory":
                    protocol.response_file(200, [], directory)
                elif scope.path == "/fifo":
                    protocol.response_file(200, [], fifo)
                elif scope.path == "/mismatch":
                    protocol.response_file(200, [("content-length", "5")], file)
                elif scope.path == "/outside":
                    protocol.response_file_range(206, [], file, 1, 10)
                else:
                    try:
                        protocol.response_file_range(206, [], file, 3, 3)
                    except ValueError:
                        protocol.response_empty(416, [])
            async with RSGIServer(app, port=0) as server:
                cases = [(b"/missing", 404), (b"/directory", 500), (b"/mismatch", 500),
                         (b"/outside", 500), (b"/", 416)]
                if hasattr(os, "mkfifo"):
                    cases.append((b"/fifo", 500))
                for path, expected in cases:
                    reply = await request(server.address, GET.replace(b"GET / ", b"GET " + path + b" "))
                    self.assertEqual(decode(reply), (expected, b""))
                    self.assertNotIn(directory.encode(), reply)

    async def test_cleanup_hook_failure_is_reported(self):
        class App:
            async def __rsgi__(self, scope, protocol):
                protocol.response_empty()
            def __rsgi_del__(self, loop):
                raise ValueError("cleanup failed")
        server = await RSGIServer(App(), port=0).start()
        self.assertEqual(decode(await request(server.address, GET)), (200, b""))
        with self.assertRaisesRegex(RuntimeError, "RSGI cleanup failed"):
            await server.shutdown()
        self.assertTrue(all(not worker.thread.is_alive() for worker in server._workers))

    async def test_free_threaded_parallel_cpu_work(self):
        barrier = threading.Barrier(2)
        async def app(scope, protocol):
            barrier.wait(timeout=4)
            wall, cpu = time.perf_counter(), time.thread_time()
            value = 1
            while time.thread_time() - cpu < 0.25:
                for i in range(5000):
                    value = (value * 33 + i) & 0xffff
            record = [threading.get_ident(), wall, time.perf_counter(), time.thread_time() - cpu, value]
            protocol.response_bytes(200, [], json.dumps(record).encode())
        async with RSGIServer(app, port=0, workers=2) as server:
            replies = await asyncio.gather(*(request(server.address, GET) for _ in range(2)))
        rows = [json.loads(decode(reply)[1]) for reply in replies]
        self.assertEqual(len({row[0] for row in rows}), 2)
        elapsed = max(row[2] for row in rows) - min(row[1] for row in rows)
        cpu = sum(row[3] for row in rows)
        ratio = cpu / elapsed
        gil = getattr(sys, "_is_gil_enabled", lambda: True)()
        print(f"RSGI CPU witness: gil={gil} elapsed={elapsed:.3f}s cpu={cpu:.3f}s ratio={ratio:.3f}", flush=True)
        self.assertGreaterEqual(cpu, 0.50)
        if gil:
            self.assertLess(ratio, 1.3)
        if sysconfig.get_config_var("Py_GIL_DISABLED"):
            self.assertFalse(gil)
