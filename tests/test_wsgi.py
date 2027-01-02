"""Real HTTP/1.1 qualification of the downstream blocking WSGI adapter."""
import asyncio
import http.client
import io
import json
import time
import sys
import threading
import unittest
from wsgiref.validate import validator

from eggdrop import WSGIServer
from test_wire import request
from test_streaming import read_chunk, small_receive_window, assert_stalled

GET = b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"


def decode(wire):
    class Socket:
        def makefile(self, *args, **kwargs):
            return io.BytesIO(wire)
    response = http.client.HTTPResponse(Socket())
    response.begin()
    return response.status, response.headers, response.read()


async def drain_tasks(server):
    await asyncio.wait_for(asyncio.gather(*tuple(server._tasks), return_exceptions=True), 5)


class WSGITest(unittest.IsolatedAsyncioTestCase):
    async def test_validator_scope_byte_headers_and_input(self):
        seen = []
        def app(env, start):
            seen.append(env)
            data = env["wsgi.input"].read(5)
            start("201 Created", [("Content-Type", "application/octet-stream"),
                                  ("Set-Cookie", "one=1"), ("Set-Cookie", "two=2"),
                                  ("X-Byte", "\xff")])
            return [data]

        async with WSGIServer(validator(app), port=0, workers=1) as server:
            status, headers, body = decode(await request(server.address,
                b"POST /a%FF%20b?q=%FF HTTP/1.1\r\nHost: localhost\r\n"
                b"X-Test: 1\r\nX-Test: 2\r\nProxy: untrusted\r\nX-Raw: \xff\r\n"
                b"Content-Type: application/octet-stream\r\nContent-Length: 5\r\n"
                b"Connection: close\r\n\r\nhello"))
            self.assertEqual((status, body), (201, b"hello"))
            self.assertEqual(headers.get_all("Set-Cookie"), ["one=1", "two=2"])
            self.assertEqual(headers["X-Byte"], "\xff")
        env = seen[0]
        self.assertEqual(env["PATH_INFO"], "/a\xff b")
        self.assertEqual(env["QUERY_STRING"], "q=%FF")
        self.assertEqual(env["HTTP_X_TEST"], "1,2")
        self.assertEqual(env["HTTP_X_RAW"], "\xff")
        self.assertNotIn("HTTP_PROXY", env)
        self.assertEqual(env["CONTENT_LENGTH"], "5")
        self.assertEqual(env["CONTENT_TYPE"], "application/octet-stream")
        self.assertEqual(env["SERVER_PROTOCOL"], "HTTP/1.1")
        self.assertEqual(env["REMOTE_ADDR"], "127.0.0.1")
        self.assertFalse(env["wsgi.multithread"])
        self.assertFalse(env["wsgi.multiprocess"])

    async def test_binary_input_readline_iterator_and_readinto(self):
        seen = []
        def app(env, start):
            inp = env["wsgi.input"]
            buf = bytearray(2)
            seen.extend([inp.read(0), inp.readline(2), inp.readline(), inp.readinto(buf),
                         bytes(buf), list(inp), inp.read(), inp.readlines()])
            start("200 OK", [("Content-Type", "text/plain")])
            return [b"ok"]

        data = b"abc\n12z\nend"
        async with WSGIServer(app, port=0) as server:
            wire = await request(server.address, b"POST / HTTP/1.1\r\nHost: localhost\r\n"
                b"Connection: close\r\nContent-Length: " + str(len(data)).encode() + b"\r\n\r\n" + data)
            self.assertEqual(decode(wire)[0], 200)
        self.assertEqual(seen, [b"", b"ab", b"c\n", 2, b"12", [b"z\n", b"end"], b"", []])

    async def test_readinto_short_body_and_unchanged_destination_on_error(self):
        seen = []
        def app(env, start):
            inp = env["wsgi.input"]
            buf = bytearray(b"######")
            try:
                count = inp.readinto(memoryview(buf)[1:5])
            except OSError:
                seen.append(("interrupted", bytes(buf)))
                raise
            seen.append((count, bytes(buf), inp.readinto(buf)))
            start("200 OK", [])
            return [b"ok"]

        async with WSGIServer(app, port=0, workers=1) as server:
            prefix = b"POST / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n"
            for framed in (
                b"Content-Length: 3\r\n\r\nabc",
                b"Transfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n0\r\n\r\n",
            ):
                self.assertEqual(decode(await request(server.address, prefix + framed))[2], b"ok")
                await drain_tasks(server)
            failed = await request(server.address, prefix +
                b"Transfer-Encoding: chunked\r\n\r\n3\r\nabc\r\ninvalid\r\n")
            self.assertNotIn(b"200 OK", failed)
            await drain_tasks(server)
        self.assertEqual(seen, [(3, b"#abc##", 0), (3, b"#abc##", 0),
                                ("interrupted", b"######")])

    async def test_flask_known_and_chunked_upload(self):
        from flask import Flask, request as flask_request
        app = Flask(__name__)
        @app.post("/echo")
        def echo():
            return flask_request.get_data(), 200, {"Content-Type": "application/octet-stream"}

        payload = b"\x00\xff" * 102400
        async with WSGIServer(app, port=0, workers=2) as server:
            for framing in (
                b"Content-Length: " + str(len(payload)).encode() + b"\r\n\r\n" + payload,
                b"Transfer-Encoding: chunked\r\n\r\n" + b"".join(
                    f"{len(part):x}\r\n".encode() + part + b"\r\n"
                    for part in (payload[:70000], payload[70000:])
                ) + b"0\r\n\r\n",
            ):
                with self.subTest(framing=framing[:40]):
                    wire = await request(server.address,
                        b"POST /echo HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n" + framing)
                    status, _, body = decode(wire)
                    self.assertEqual(status, 200)
                    self.assertEqual(body, payload)
        if sysconfig_free_threaded():
            self.assertFalse(sys._is_gil_enabled())

    async def test_input_demand_and_early_rejection(self):
        loop = asyncio.get_running_loop()
        entered, first = asyncio.Event(), asyncio.Event()
        demand = threading.Event()
        received = []
        def app(env, start):
            if env["PATH_INFO"] == "/reject":
                start("403 Forbidden", [])
                return [b"no"]
            loop.call_soon_threadsafe(entered.set)
            if not demand.wait(5):
                raise RuntimeError("test deadline")
            received.append(env["wsgi.input"].read(3))
            loop.call_soon_threadsafe(first.set)
            received.append(env["wsgi.input"].read())
            start("200 OK", [])
            return [b"ok"]

        async with WSGIServer(app, port=0) as server:
            prefix = b"POST /reject HTTP/1.1\r\nHost: localhost\r\nContent-Length: 6\r\nExpect: 100-continue\r\n\r\n"
            wire = await request(server.address, prefix)
            self.assertIn(b"403", wire)
            self.assertNotIn(b"100 Continue", wire)
            reader, writer = await asyncio.open_connection(*server.address)
            try:
                writer.write(prefix.replace(b"/reject", b"/accept"))
                await writer.drain()
                await asyncio.wait_for(entered.wait(), 3)
                with self.assertRaises(asyncio.TimeoutError):
                    await asyncio.wait_for(reader.read(1), 0.15)
                demand.set()
                self.assertIn(b"100 Continue", await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 3))
                writer.write(b"abc")
                await writer.drain()
                await asyncio.wait_for(first.wait(), 3)
                self.assertEqual(received, [b"abc"])
                writer.write(b"def")
                await writer.drain()
                self.assertIn(b"200", await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 3))
                self.assertEqual(await read_chunk(reader), b"ok")
                self.assertEqual(await read_chunk(reader), b"")
                self.assertEqual(received, [b"abc", b"def"])
            finally:
                demand.set()
                writer.close()
                await writer.wait_closed()

    async def test_empty_yield_allows_exc_info_replacement(self):
        loop = asyncio.get_running_loop()
        reached = asyncio.Event()
        release = threading.Event()
        closed = []
        def app(env, start):
            start("200 OK", [("X-Old", "bad")])
            try:
                yield b""
                loop.call_soon_threadsafe(reached.set)
                if not release.wait(5):
                    raise RuntimeError("test deadline")
                try:
                    raise ValueError("hidden")
                except ValueError:
                    start("422 Unprocessable Entity", [("X-New", "yes")], sys.exc_info())
                yield b"replacement"
            finally:
                closed.append(True)
        async with WSGIServer(app, port=0) as server:
            reader, writer = await asyncio.open_connection(*server.address)
            try:
                writer.write(GET)
                await writer.drain()
                await asyncio.wait_for(reached.wait(), 3)
                with self.assertRaises(asyncio.TimeoutError):
                    await asyncio.wait_for(reader.read(1), 0.15)
                release.set()
                status, headers, body = decode(await asyncio.wait_for(reader.read(), 5))
                self.assertEqual((status, body), (422, b"replacement"))
                self.assertNotIn("X-Old", headers)
                self.assertEqual(headers["X-New"], "yes")
                await drain_tasks(server)
            finally:
                release.set()
                writer.close()
                await writer.wait_closed()
        self.assertEqual(closed, [True])

    async def test_write_and_iterator_order_terminal_before_close(self):
        loop = asyncio.get_running_loop()
        close_entered, finished = asyncio.Event(), asyncio.Event()
        release_yield = threading.Event()
        release_close = threading.Event()
        closed = []
        def app(env, start):
            if env["PATH_INFO"] == "/health":
                start("200 OK", [])
                return [b"healthy"]
            write = start("200 OK", [("Content-Type", "text/plain")])
            class Body:
                def __iter__(self):
                    write(b"write1")
                    if not release_yield.wait(5):
                        raise RuntimeError("test deadline")
                    yield b"yield1"
                    write(b"write2")
                    yield b"yield2"
                def close(self):
                    closed.append(True)
                    loop.call_soon_threadsafe(close_entered.set)
                    release_close.wait(5)
                    loop.call_soon_threadsafe(finished.set)
            return Body()
        async with WSGIServer(app, port=0, workers=1) as server:
            reader, writer = await asyncio.open_connection(*server.address)
            try:
                writer.write(GET.replace(b"Connection: close\r\n", b""))
                await writer.drain()
                head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 3)
                self.assertIn(b"200", head)
                self.assertEqual(await read_chunk(reader), b"write1")
                release_yield.set()
                chunks = []
                while chunk := await read_chunk(reader):
                    chunks.append(chunk)
                self.assertEqual(b"".join(chunks), b"yield1write2yield2")
                await asyncio.wait_for(close_entered.wait(), 3)
                self.assertFalse(finished.is_set())
                refused = await request(server.address, GET.replace(b"GET / ", b"GET /health "))
                self.assertEqual(decode(refused)[0], 503)
                release_close.set()
                await asyncio.wait_for(finished.wait(), 3)
                await drain_tasks(server)
                self.assertEqual(decode(await request(server.address, GET.replace(b"GET / ", b"GET /health ")))[2], b"healthy")
            finally:
                release_yield.set()
                release_close.set()
                writer.close()
                await writer.wait_closed()
        self.assertEqual(closed, [True])

    async def test_empty_write_commits_before_later_iteration(self):
        release = threading.Event()
        def app(env, start):
            write = start("200 OK", [])
            write(b"")
            if not release.wait(5):
                raise RuntimeError("test deadline")
            return [b"after"]
        async with WSGIServer(app, port=0) as server:
            reader, writer = await asyncio.open_connection(*server.address)
            try:
                writer.write(GET)
                await writer.drain()
                self.assertIn(b"200", await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 3))
                release.set()
                self.assertEqual(await read_chunk(reader), b"after")
                self.assertEqual(await read_chunk(reader), b"")
            finally:
                release.set()
                writer.close()
                await writer.wait_closed()

    async def test_post_commit_exc_info_truncates_and_closes(self):
        release = threading.Event()
        closed = []
        def app(env, start):
            start("200 OK", [])
            try:
                yield b"first"
                if not release.wait(5):
                    raise RuntimeError("test deadline")
                try:
                    raise ValueError("SECRET-DO-NOT-REFLECT")
                except ValueError:
                    start("500 Error", [], sys.exc_info())
                yield b"forbidden"
            finally:
                closed.append(True)
        async with WSGIServer(app, port=0) as server:
            reader, writer = await asyncio.open_connection(*server.address)
            try:
                writer.write(GET)
                await writer.drain()
                self.assertIn(b"200", await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 3))
                self.assertEqual(await read_chunk(reader), b"first")
                release.set()
                self.assertEqual(await asyncio.wait_for(reader.read(), 5), b"")
                await drain_tasks(server)
            finally:
                release.set()
                writer.close()
                await writer.wait_closed()
        self.assertEqual(closed, [True])

    async def test_read_disconnect_retains_slot_until_close(self):
        loop = asyncio.get_running_loop()
        entered, cleaning, finished = asyncio.Event(), asyncio.Event(), asyncio.Event()
        release = threading.Event()
        errors = []
        def app(env, start):
            if env["PATH_INFO"] == "/health":
                start("200 OK", [])
                return [b"ok"]
            class Body:
                def __iter__(self):
                    loop.call_soon_threadsafe(entered.set)
                    try:
                        env["wsgi.input"].read()
                    except OSError as err:
                        errors.append(type(err))
                        raise
                    yield b"must not return success"
                def close(self):
                    loop.call_soon_threadsafe(cleaning.set)
                    release.wait(8)
                    loop.call_soon_threadsafe(finished.set)
            return Body()
        async with WSGIServer(app, port=0, workers=1) as server:
            reader, writer = await asyncio.open_connection(*server.address)
            try:
                writer.write(b"POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 100\r\n\r\nabc")
                await writer.drain()
                await asyncio.wait_for(entered.wait(), 3)
                writer.transport.abort()
                await asyncio.wait_for(cleaning.wait(), 5)
                self.assertEqual(errors, [OSError])
                health = GET.replace(b"GET / ", b"GET /health ")
                self.assertEqual(decode(await request(server.address, health))[0], 503)
                release.set()
                await asyncio.wait_for(finished.wait(), 3)
                await drain_tasks(server)
                self.assertEqual(decode(await request(server.address, health))[2], b"ok")
            finally:
                release.set()
                writer.close()

    async def test_slow_reader_blocks_worker_and_disconnect_recovers(self):
        loop = asyncio.get_running_loop()
        started, closed = asyncio.Event(), asyncio.Event()
        count = 0
        count_lock = threading.Lock()
        limit = 512
        def app(env, start):
            nonlocal count
            start("200 OK", [])
            if env["PATH_INFO"] == "/health":
                yield b"ok"
                return
            try:
                for _ in range(limit):
                    yield b"x" * 65536
                    with count_lock:
                        count += 1
                    loop.call_soon_threadsafe(started.set)
            finally:
                loop.call_soon_threadsafe(closed.set)
        async with WSGIServer(app, port=0, workers=1) as server:
            reader, writer = await small_receive_window(server.address)
            try:
                writer.transport.pause_reading()
                writer.write(GET)
                await writer.drain()
                await asyncio.wait_for(started.wait(), 3)
                def sample():
                    with count_lock:
                        return count
                await assert_stalled(self, sample, limit, closed.is_set)
                self.assertEqual(decode(await request(server.address, GET))[0], 503)
            finally:
                writer.transport.abort()
            await asyncio.wait_for(closed.wait(), 5)
            await drain_tasks(server)
            self.assertEqual(decode(await request(server.address, GET.replace(b"GET / ", b"GET /health ")))[2], b"ok")

    async def test_chunked_overflow_is_not_eof(self):
        errors = []
        def app(env, start):
            try:
                env["wsgi.input"].read()
            except OSError:
                errors.append("interrupted")
                raise
            start("200 OK", [])
            return [b"must not succeed"]
        async with WSGIServer(app, port=0) as server:
            count = 1024 * 1024 + 1
            wire = await request(server.address, b"POST / HTTP/1.1\r\nHost: localhost\r\n"
                b"Connection: close\r\nTransfer-Encoding: chunked\r\n\r\n" +
                f"{count:x}\r\n".encode() + b"x" * count + b"\r\n0\r\n\r\n")
            self.assertIn(b"413", wire)
            self.assertNotIn(b"must not succeed", wire)
            await drain_tasks(server)
        self.assertEqual(errors, ["interrupted"])

    async def test_bad_response_headers_and_before_commit_failure(self):
        for bad_header in [("Transfer-Encoding", "chunked"), ("X-Bad", "x\r\ny"),
                           ("Content-Length", "x")]:
            def app(env, start):
                start("200 OK", [bad_header])
                return [b"SECRET-DO-NOT-REFLECT"]
            async with WSGIServer(app, port=0) as server:
                wire = await request(server.address, GET)
                self.assertIn(b"500", wire)
                self.assertNotIn(b"SECRET-DO-NOT-REFLECT", wire)

    async def test_known_length_and_head(self):
        from flask import Flask
        app = Flask(__name__)
        @app.get("/")
        def get():
            return b"hello"
        async with WSGIServer(app, port=0) as server:
            status, headers, body = decode(await request(server.address, GET))
            self.assertEqual((status, headers["Content-Length"], body), (200, "5", b"hello"))
            head = await request(server.address, GET.replace(b"GET ", b"HEAD "))
            h, content = head.split(b"\r\n\r\n", 1)
            self.assertIn(b"200", h)
            self.assertIn(b"content-length: 5", h.lower())
            self.assertEqual(content, b"")

    async def test_empty_declared_length_mismatch_fails_before_commit(self):
        def app(env, start):
            start("200 OK", [("Content-Length", "2")])
            return []
        async with WSGIServer(app, port=0) as server:
            status, _, body = decode(await request(server.address, GET))
            self.assertEqual(status, 500)
            self.assertNotIn(b"declared length", body)

    async def test_shutdown_reports_uncooperative_worker_and_retry(self):
        loop = asyncio.get_running_loop()
        entered, finished = asyncio.Event(), asyncio.Event()
        release = threading.Event()
        def app(env, start):
            loop.call_soon_threadsafe(entered.set)
            release.wait(20)
            loop.call_soon_threadsafe(finished.set)
            start("200 OK", [])
            return [b"late"]
        server = await WSGIServer(app, port=0, workers=1).start()
        reader, writer = await asyncio.open_connection(*server.address)
        try:
            writer.write(GET)
            await writer.drain()
            await asyncio.wait_for(entered.wait(), 3)
            with self.assertRaisesRegex(RuntimeError, "did not drain"):
                await asyncio.wait_for(server.shutdown(), 10)
            self.assertFalse(finished.is_set())
            self.assertTrue(any(not task.done() for task in server._tasks))
            release.set()
            await asyncio.wait_for(finished.wait(), 3)
            await drain_tasks(server)
            await server.shutdown()
            self.assertFalse(server._tasks)
        finally:
            release.set()
            writer.close()
            await writer.wait_closed()
            await server.shutdown()

    async def test_free_threaded_cpu_overlap_witness(self):
        barrier = threading.Barrier(2)
        def app(env, start):
            barrier.wait(timeout=4)
            wall, cpu = time.perf_counter(), time.thread_time()
            value = 1
            while time.thread_time() - cpu < 0.25:
                for i in range(5000):
                    value = (value * 33 + i) & 0xffff
            result = [threading.get_ident(), wall, time.perf_counter(), time.thread_time() - cpu, value]
            start("200 OK", [])
            return [json.dumps(result).encode()]
        async with WSGIServer(app, port=0, workers=2) as server:
            replies = await asyncio.gather(*(request(server.address, GET) for _ in range(2)))
        records = [json.loads(decode(reply)[2]) for reply in replies]
        self.assertEqual(len({r[0] for r in records}), 2)
        elapsed = max(r[2] for r in records) - min(r[1] for r in records)
        cpu = sum(r[3] for r in records)
        ratio = cpu / elapsed
        gil = getattr(sys, "_is_gil_enabled", lambda: True)()
        print(f"WSGI CPU witness: gil={gil} elapsed={elapsed:.3f}s cpu={cpu:.3f}s ratio={ratio:.3f}", flush=True)
        self.assertGreaterEqual(cpu, 0.5)
        if gil:
            self.assertLess(ratio, 1.3)
        if sysconfig_free_threaded():
            self.assertFalse(gil)

    async def test_worker_base_exception_is_contained(self):
        def app(env, start):
            if env["PATH_INFO"] == "/abort":
                raise SystemExit("SECRET-DO-NOT-REFLECT")
            start("200 OK", [])
            return [b"ok"]

        async with WSGIServer(app, port=0, workers=1) as server:
            wire = await request(server.address, GET.replace(b"GET / ", b"GET /abort "))
            self.assertEqual(decode(wire)[0], 500)
            self.assertNotIn(b"SECRET-DO-NOT-REFLECT", wire)
            await drain_tasks(server)
            self.assertEqual(decode(await request(server.address, GET))[2], b"ok")

    async def test_worker_bounds_and_independent_blocking_requests(self):
        loop = asyncio.get_running_loop()
        both = asyncio.Event()
        release = threading.Event()
        lock = threading.Lock()
        identities = set()
        def app(env, start):
            if env["PATH_INFO"] == "/hold":
                with lock:
                    identities.add(threading.get_ident())
                    if len(identities) == 2:
                        loop.call_soon_threadsafe(both.set)
                if not release.wait(5):
                    raise RuntimeError("test deadline")
            start("200 OK", [])
            return [b"ok"]
        for value in (0, 33, True, 1.0):
            with self.assertRaises(ValueError):
                WSGIServer(app, workers=value)
        async with WSGIServer(app, port=0, workers=2) as server:
            wire = GET.replace(b"GET / ", b"GET /hold ")
            tasks = [asyncio.create_task(request(server.address, wire)) for _ in range(2)]
            try:
                await asyncio.wait_for(both.wait(), 3)
                self.assertEqual(decode(await request(server.address, GET))[0], 503)
            finally:
                release.set()
                replies = await asyncio.gather(*tasks)
            self.assertEqual([decode(reply)[2] for reply in replies], [b"ok", b"ok"])
        self.assertEqual(len(identities), 2)


    async def test_early_output_abandons_unread_wsgi_input(self):
        seen = []
        def app(env, start):
            write = start("200 OK", [])
            write(b"first")
            try:
                env["wsgi.input"].read(1)
            except OSError:
                seen.append("interrupted")
            return [b"second"]

        async with WSGIServer(app, port=0, workers=1) as server:
            wire = await request(server.address,
                b"POST / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n"
                b"Content-Length: 5\r\nExpect: 100-continue\r\n\r\n")
            status, _, body = decode(wire)
            self.assertEqual((status, body), (200, b"firstsecond"))
            self.assertNotIn(b"100 Continue", wire)
        self.assertEqual(seen, ["interrupted"])


def sysconfig_free_threaded():
    import sysconfig
    return bool(sysconfig.get_config_var("Py_GIL_DISABLED"))
