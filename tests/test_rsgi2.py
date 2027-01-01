"""RSGI 2.0 HTTP preview exercised through installed EggDrop sockets."""
import asyncio
import json
from pathlib import Path
import sys
import sysconfig
import tempfile
import threading
import unittest

from eggdrop import RSGIServer
from eggdrop.rsgi import ProtocolClosed, ProtocolError
from test_rsgi import GET, post
from test_examples import decode
from test_wire import request
from test_streaming import read_chunk, small_receive_window


def get(path):
    return GET.replace(b"GET / ", b"GET " + path + b" ")


class RSGI2Tests(unittest.IsolatedAsyncioTestCase):
    async def test_version_and_bounded_body_and_response(self):
        async def app(scope, proto):
            self.assertEqual(scope.rsgi_version, "2.0")
            self.assertEqual(scope.proto, "http")
            self.assertIsNone(scope.authority)
            self.assertFalse(hasattr(proto, "response_str"))
            if scope.path == "/whole":
                body = await proto.read()
                with self.assertRaises(ProtocolError):
                    proto.read()
                proto.write_bytes(200, [], body)
                proto.write_str(201, [], "ignored")
                with self.assertRaises(ProtocolError):
                    proto.writer(200, [])
            elif scope.path == "/chunks":
                reader = proto.reader()
                chunks = []
                while True:
                    chunk, eof = await reader.read()
                    chunks.append(chunk)
                    if eof:
                        break
                with self.assertRaises(ProtocolClosed):
                    await reader.read()
                with self.assertRaises(ProtocolError):
                    proto.reader()
                proto.write_bytes(200, [], b"".join(chunks))
            elif scope.path == "/iter":
                reader = proto.reader()
                body = b"".join([chunk async for chunk in reader])
                tx = proto.writer(200, [])
                await tx.write_str("prefix")
                await tx.write_bytes(body)
            elif scope.path == "/empty":
                proto.write(204, [])
            elif scope.path == "/scope":
                proto.write_str(200, [("set-cookie", "a=1"), ("set-cookie", "b=2")],
                                json.dumps([scope.http_version, scope.method, scope.path,
                                            scope.query_string, scope.headers.get_all("x-repeat")]))
            elif scope.path == "/bad":
                proto.write_str(200, [("x-bad", "a\r\nb")], "secret")
        body = b"\x00\xff" * 102400
        async with RSGIServer(app, port=0, rsgi_version="2.0") as server:
            for path, expected in ((b"/whole", body), (b"/chunks", body), (b"/iter", b"prefix" + body)):
                self.assertEqual(decode(await request(server.address, post(body, chunked=True, path=path))),
                                 (200, expected))
            self.assertEqual(decode(await request(server.address, get(b"/empty"))), (204, b""))
            self.assertEqual(decode(await request(server.address, GET)), (500, b""))
            self.assertEqual(decode(await request(server.address, get(b"/bad"))), (500, b""))
            wire = get(b"/scope?q=%2F").replace(b"Host:", b"X-Repeat: one\r\nX-Repeat: two\r\nHost:")
            reply = await request(server.address, wire)
            self.assertEqual(reply.lower().count(b"set-cookie:"), 2)
            self.assertEqual(json.loads(decode(reply)[1]), ["1.1", "GET", "/scope", "q=%2F", ["one", "two"]])
        if sysconfig.get_config_var("Py_GIL_DISABLED"):
            self.assertFalse(sys._is_gil_enabled())

    async def test_noarg_hooks_per_worker_and_default_legacy(self):
        records = []
        lock = threading.Lock()

        class App:
            def __rsgi_init__(self):
                self.thread = threading.get_ident()
                with lock:
                    records.append(("init", self.thread))

            def __rsgi_del__(self):
                self.assert_owner()
                with lock:
                    records.append(("del", self.thread))

            def assert_owner(self):
                if self.thread != threading.get_ident():
                    raise AssertionError("wrong owner thread")

            async def __rsgi__(self, scope, proto):
                self.assert_owner()
                proto.write_str(200, [], str(self.thread))

        async with RSGIServer(App, app_factory=True, workers=2, port=0, rsgi_version="2.0") as server:
            self.assertEqual(len({decode(w)[1] for w in await asyncio.gather(
                *(request(server.address, GET) for _ in range(2)))}), 2)
        self.assertEqual(len(records), 4)
        self.assertEqual({i for k, i in records if k == "init"}, {i for k, i in records if k == "del"})

        async def old(scope, proto):
            proto.response_str(200, [], scope.rsgi_version)

        async with RSGIServer(old, port=0) as server:
            self.assertEqual(decode(await request(server.address, GET)), (200, b"1.6"))
        with self.assertRaises(ValueError):
            RSGIServer(old, rsgi_version="3.0")

    async def test_watch_disconnect_and_admission_recovery(self):
        control = asyncio.get_running_loop()
        entered, notified, cleaned = asyncio.Event(), asyncio.Event(), asyncio.Event()

        async def app(scope, proto):
            if scope.path == "/health":
                proto.write_str(200, [], "ok")
                return
            try:
                control.call_soon_threadsafe(entered.set)
                await proto.watch()
                control.call_soon_threadsafe(notified.set)
            finally:
                control.call_soon_threadsafe(cleaned.set)

        async with RSGIServer(app, port=0, max_tasks=1, rsgi_version="2.0") as server:
            _, writer = await asyncio.open_connection(*server.address)
            try:
                writer.write(GET)
                await writer.drain()
                await asyncio.wait_for(entered.wait(), 3)
                self.assertEqual(decode(await request(server.address, get(b"/health")))[0], 503)
            finally:
                writer.transport.abort()
            await asyncio.wait_for(notified.wait(), 3)
            await asyncio.wait_for(cleaned.wait(), 3)
            async with asyncio.timeout(4):
                while True:
                    status, data = decode(await request(server.address, get(b"/health")))
                    if status == 200:
                        self.assertEqual(data, b"ok")
                        break
                    self.assertEqual(status, 503)
                    await asyncio.sleep(0.02)

    async def test_trusted_file_range_and_invalid_file(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "fixture"
            path.write_bytes(b"0123456789")
            async def app(scope, proto):
                if scope.path == "/range":
                    proto.write_file_range(206, [("content-length", "3")], path, 2, 5)
                elif scope.path == "/missing":
                    proto.write_file(200, [], path.with_name("missing"))
                else:
                    proto.write_file(200, [], path)

            async with RSGIServer(app, port=0, rsgi_version="2.0") as server:
                self.assertEqual(decode(await request(server.address, GET)), (200, b"0123456789"))
                self.assertEqual(decode(await request(server.address, get(b"/range"))), (206, b"234"))
                self.assertEqual(decode(await request(server.address, get(b"/missing"))), (404, b""))

    async def test_no_websocket_upgrade_in_preview(self):
        async def app(scope, proto):
            self.assertEqual(scope.proto, "http")
            proto.write(404, [])
        async with RSGIServer(app, port=0, rsgi_version="2.0") as server:
            wire = (b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade, close\r\n"
                    b"Upgrade: websocket\r\nSec-WebSocket-Version: 13\r\n"
                    b"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n")
            self.assertNotEqual(decode(await request(server.address, wire))[0], 101)

    async def test_writer_abort_truncates_and_keeps_application_admission(self):
        for known in (False, True):
            with self.subTest(known_length=known):
                abort_now = threading.Event()
                aborted = threading.Event()
                release = threading.Event()
                outcome = []

                async def app(scope, proto):
                    if scope.path == "/health":
                        proto.write_str(200, [], "ok")
                        return
                    headers = [("content-length", "6")] if known else []
                    tx = proto.writer(200, headers)
                    await tx.write_bytes(b"abc")
                    while not abort_now.is_set():
                        await asyncio.sleep(0.005)
                    outcome.append(tx.abort())
                    outcome.append(tx.abort())
                    with self.assertRaises(ProtocolClosed):
                        await tx.write_bytes(b"def")
                    aborted.set()
                    while not release.is_set():
                        await asyncio.sleep(0.005)

                async with RSGIServer(app, port=0, max_tasks=1, rsgi_version="2.0") as server:
                    reader, writer = await asyncio.open_connection(*server.address)
                    try:
                        writer.write(GET)
                        await writer.drain()
                        head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 3)
                        self.assertIn(b"200", head)
                        if known:
                            self.assertIn(b"content-length: 6", head.lower())
                            self.assertEqual(await asyncio.wait_for(reader.readexactly(3), 3), b"abc")
                        else:
                            self.assertIn(b"transfer-encoding: chunked", head.lower())
                            self.assertEqual(await read_chunk(reader), b"abc")
                        abort_now.set()
                        self.assertEqual(await asyncio.wait_for(reader.read(), 5), b"")
                        self.assertTrue(await asyncio.to_thread(aborted.wait, 3))
                        self.assertEqual(outcome, [True, False])
                        self.assertEqual(server.admission.owned, 1)
                        self.assertEqual(decode(await request(server.address, get(b"/health")))[0], 503)
                    finally:
                        abort_now.set()
                        release.set()
                        writer.close()
                        await writer.wait_closed()
                    async with asyncio.timeout(5):
                        while server.admission.owned:
                            await asyncio.sleep(0.01)
                    self.assertEqual(decode(await request(server.address, get(b"/health"))),
                                     (200, b"ok"))

    async def test_writer_abort_refuses_final_handoff_and_suppressed_body(self):
        seen = threading.Event()
        outcome = threading.Event()
        results = []

        async def app(scope, proto):
            if scope.path == "/full":
                tx = proto.writer(200, [("content-length", "3")])
                await tx.write_bytes(b"abc")
                while not seen.is_set():
                    await asyncio.sleep(0.005)
                results.append(tx.abort())
                results.append(tx.abort())
                outcome.set()
            elif scope.path == "/zero":
                tx = proto.writer(200, [("content-length", "0")])
                self.assertFalse(tx.abort())
            else:
                tx = proto.writer(200 if scope.method == "HEAD" else 204, [])
                await tx.write_bytes(b"a")
                self.assertFalse(tx.abort())
                await tx.write_bytes(b"bc")

        async with RSGIServer(app, port=0, rsgi_version="2.0") as server:
            reader, writer = await asyncio.open_connection(*server.address)
            try:
                writer.write(get(b"/full"))
                await writer.drain()
                head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 3)
                self.assertIn(b"content-length: 3", head.lower())
                self.assertEqual(await asyncio.wait_for(reader.readexactly(3), 3), b"abc")
                seen.set()
                self.assertTrue(await asyncio.to_thread(outcome.wait, 3))
                self.assertEqual(results, [False, False])
                self.assertEqual(await asyncio.wait_for(reader.read(), 3), b"")
            finally:
                seen.set()
                writer.close()
                await writer.wait_closed()
            self.assertEqual(decode(await request(server.address, get(b"/zero"))), (200, b""))
            self.assertEqual(decode(await request(server.address, get(b"/empty"))), (204, b""))
            head = await request(server.address, GET.replace(b"GET ", b"HEAD ", 1))
            headers, body = head.split(b"\r\n\r\n", 1)
            self.assertIn(b"content-length: 3", headers.lower())
            self.assertEqual(body, b"")

    async def test_writer_abort_wakes_bounded_pending_writes(self):
        aborted = threading.Event()
        outcome = []

        async def app(scope, proto):
            if scope.path == "/health":
                proto.write_str(200, [], "ok")
                return
            tx = proto.writer(200, [])
            piece = b"x" * 65536

            async def fill():
                for _ in range(512):
                    await tx.write_bytes(piece)

            first = asyncio.create_task(fill())
            second = None
            try:
                async with asyncio.timeout(8):
                    while tx._inner._pending_writable is None or tx._inner._pending_writable.is_set():
                        self.assertFalse(first.done())
                        await asyncio.sleep(0)
                second = asyncio.create_task(tx.write_bytes(b"second"))
                await asyncio.sleep(0)
                self.assertFalse(first.done())
                self.assertFalse(second.done())
                outcome.append(tx.abort())
                for task in (first, second):
                    with self.assertRaises(ProtocolClosed):
                        await asyncio.wait_for(task, 3)
                outcome.append(tx.abort())
                aborted.set()
            finally:
                for task in (first, second):
                    if task is not None and not task.done():
                        task.cancel()
                        await asyncio.gather(task, return_exceptions=True)

        async with RSGIServer(app, port=0, max_tasks=1, rsgi_version="2.0") as server:
            _, writer = await small_receive_window(server.address)
            try:
                writer.transport.pause_reading()
                writer.write(GET)
                await writer.drain()
                self.assertTrue(await asyncio.to_thread(aborted.wait, 12))
                self.assertEqual(outcome, [True, False])
                writer.transport.abort()
            finally:
                writer.close()
                await writer.wait_closed()
            async with asyncio.timeout(5):
                while server.admission.owned:
                    await asyncio.sleep(0.01)
            self.assertEqual(decode(await request(server.address, get(b"/health"))), (200, b"ok"))
