"""Actual sockets and the pinned stable RSGI WebSocket reference."""
import asyncio
import base64
import contextlib
import hashlib
import json
import struct
import sys
import sysconfig
import threading
import time
import unittest
from importlib.metadata import version

from eggdrop import RSGIServer
from eggdrop.rsgi import ProtocolClosed, ProtocolError, WebsocketMessageType
from test_rsgi import reference_server
from test_streaming import assert_pending_write_stalled, small_receive_window
from test_websocket import HANDSHAKE, KEY, connect, frame, read_frame
from test_wire import request

GET = b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
ACCEPT = base64.b64encode(hashlib.sha1(KEY + b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest())


async def portable(scope, protocol):
    if scope.proto == "http":
        protocol.response_str(200, [], "HTTP")
        return
    if scope.path == "/deny":
        protocol.close(401)
        return
    if scope.path == "/implicit":
        return
    tx = await protocol.accept()
    record = {
        "proto": scope.proto, "scheme": scope.scheme, "version": scope.rsgi_version,
        "http": scope.http_version, "method": scope.method, "path": scope.path,
        "query": scope.query_string, "authority": scope.authority,
        "headers": scope.headers.get_all("x-repeat"),
    }
    await tx.send_str(json.dumps(record))
    for _ in range(2):
        msg = await tx.receive()
        if msg.kind == 1:
            await tx.send_bytes(msg.data)
        elif msg.kind == 2:
            await tx.send_str(msg.data)
        else:
            return
    # The stable interface interprets status only before accept.
    protocol.close(401)


async def exercise_portable(address):
    wire = HANDSHAKE.replace(b"\r\n\r\n", b"\r\nX-Repeat: one\r\nX-Repeat: two\r\n\r\n")
    results = []
    for path in (b"/deny", b"/implicit"):
        r, w, head = await connect(address, wire.replace(b"/socket", path))
        try:
            results.append(int(head.split(b" ", 2)[1]))
            assert b"content-length: 0" in head.lower(), head
        finally:
            w.close()
            await w.wait_closed()
    r, w, head = await connect(address, wire.replace(b"/socket", b"/a%20b"))
    try:
        assert int(head.split(b" ", 2)[1]) == 101, head
        assert next(line.split(b": ", 1)[1] for line in head.split(b"\r\n")
                if line.lower().startswith(b"sec-websocket-accept:")) == ACCEPT, head
        assert b"sec-websocket-protocol:" not in head.lower(), head
        opcode, data = await read_frame(r)
        assert opcode == 1
        results.append(json.loads(data))
        w.write(frame(1, b"hel", fin=False) + frame(9, b"ping") + frame(0, b"lo"))
        await w.drain()
        results.extend([await read_frame(r), await read_frame(r)])
        payload = bytes(range(256)) * 300
        w.write(frame(2, payload))
        await w.drain()
        results.append(await read_frame(r))
        results.append(await read_frame(r))
        w.write(frame(8))
        await w.drain()
    finally:
        w.close()
        await w.wait_closed()
    return results


async def accepted_io(protocol, rsgi_version):
    if rsgi_version == "2.0":
        reader, writer = await protocol.accept()
        return reader.read, writer.write_bytes, writer.write_str
    transport = await protocol.accept()
    return transport.receive, transport.send_bytes, transport.send_str


class RSGIWebSocketTests(unittest.IsolatedAsyncioTestCase):
    async def test_pinned_reference_differential(self):
        self.assertEqual(version("granian"), "2.8.10")
        async with reference_server(portable, websockets=True) as address:
            reference = await exercise_portable(address)
        async with RSGIServer(portable, workers=2, port=0) as server:
            actual = await exercise_portable(server.address)
            self.assertIn(b"HTTP", await request(server.address, GET))
        self.assertEqual(actual, reference)
        self.assertEqual(actual[:2], [401, 403])
        self.assertEqual(actual[2], {
            "proto": "ws", "scheme": "http", "version": "1.6", "http": "1.1",
            "method": "GET", "path": "/a b", "query": "q=%2F", "authority": None,
            "headers": ["one", "two"],
        })
        self.assertEqual(actual[3:5], [(10, b"ping"), (1, b"hello")])
        self.assertEqual(actual[-2], (2, bytes(range(256)) * 300))
        self.assertEqual(actual[-1], (8, b""))
        if sysconfig.get_config_var("Py_GIL_DISABLED"):
            self.assertFalse(sys._is_gil_enabled())

    async def test_peer_close_and_shared_admission_through_cleanup(self):
        for rsgi_version in ("1.6", "2.0"):
            with self.subTest(rsgi_version=rsgi_version):
                await self._peer_close_and_shared_admission_through_cleanup(rsgi_version)

    async def _peer_close_and_shared_admission_through_cleanup(self, rsgi_version):
        control = asyncio.get_running_loop()
        received = asyncio.Event()
        release = threading.Event()
        records = []

        async def app(scope, protocol):
            if scope.proto == "http":
                (protocol.write_str if rsgi_version == "2.0" else protocol.response_str)(200, [], "ready")
                return
            receive, _, _ = await accepted_io(protocol, rsgi_version)
            msg = await receive()
            records.append((msg.kind, msg.data))
            try:
                await receive()
            except ProtocolClosed:
                records.append("closed")
            control.call_soon_threadsafe(received.set)
            # The app may be canceled after seeing the close; retain its slot.
            while not release.is_set():
                try:
                    await asyncio.sleep(0.01)
                except asyncio.CancelledError:
                    continue

        async with RSGIServer(app, port=0, max_tasks=1, rsgi_version=rsgi_version) as server:
            r, w, head = await connect(server.address)
            try:
                self.assertIn(b"101", head)
                payload = struct.pack("!H", 1001) + b"leaving"
                w.write(frame(8, payload))
                await w.drain()
                self.assertEqual(await read_frame(r), (8, payload))
                await asyncio.wait_for(received.wait(), 3)
                self.assertEqual(records, [(WebsocketMessageType.close, None), "closed"])
                held = server.admission
                self.assertEqual((held.capacity, held.available, held.owned,
                                  held.websocket_admitted, held.http_admitted), (1, 0, 1, 1, 0))
                self.assertIn(b"503", await request(server.address, GET))
                self.assertEqual(server.admission.http_rejected, 1)
                r2, w2, denied = await connect(server.address)
                self.assertIn(b"503", denied)
                w2.close()
                await w2.wait_closed()
            finally:
                release.set()
                w.close()
                await w.wait_closed()
            async with asyncio.timeout(5):
                while server.admission.owned:
                    await asyncio.sleep(.02)
            self.assertEqual(server.admission.available, 1)
            self.assertIn(b"ready", await request(server.address, GET))
            self.assertEqual(server.admission.http_admitted, 1)

    async def test_cancelled_read_retains_demand_and_rejects_overlap(self):
        async def app(scope, protocol):
            tx = await protocol.accept()
            pending = asyncio.create_task(tx.receive())
            await asyncio.sleep(0)
            try:
                await tx.receive()
            except ProtocolError:
                await tx.send_str("overlap")
            pending.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await pending
            await tx.send_str("ready")
            msg = await tx.receive()
            await tx.send_str(msg.data)
            protocol.close()

        async with RSGIServer(app, port=0) as server:
            r, w, head = await connect(server.address)
            try:
                self.assertIn(b"101", head)
                self.assertEqual(await read_frame(r), (1, b"overlap"))
                self.assertEqual(await read_frame(r), (1, b"ready"))
                w.write(frame(1, b"retained"))
                await w.drain()
                self.assertEqual(await read_frame(r), (1, b"retained"))
                self.assertEqual(await read_frame(r), (8, b""))
                w.write(frame(8))
                await w.drain()
            finally:
                w.close()
                await w.wait_closed()

    async def test_data_before_peer_close_is_delivered_in_wire_order(self):
        control = asyncio.get_running_loop()
        complete = asyncio.Event()
        records = []

        async def app(scope, protocol):
            tx = await protocol.accept()
            pending = asyncio.create_task(tx.receive())
            await asyncio.sleep(0)
            await tx.send_str("ready")
            for first in (True, False):
                msg = await pending if first else await tx.receive()
                records.append((msg.kind, msg.data))
            control.call_soon_threadsafe(complete.set)

        async with RSGIServer(app, port=0) as server:
            r, w, head = await connect(server.address)
            try:
                self.assertIn(b"101", head)
                self.assertEqual(await read_frame(r), (1, b"ready"))
                w.write(frame(1, b"last") + frame(8, struct.pack("!H", 1000)))
                await w.drain()
                self.assertEqual(await read_frame(r), (8, struct.pack("!H", 1000)))
                await asyncio.wait_for(complete.wait(), 3)
                self.assertEqual(records, [(2, "last"), (0, None)])
            finally:
                w.close()
                await w.wait_closed()

    async def test_abrupt_peer_loss_and_shutdown_cleanup(self):
        for rsgi_version in ("1.6", "2.0"):
            with self.subTest(rsgi_version=rsgi_version):
                await self._abrupt_peer_loss_and_shutdown_cleanup(rsgi_version)

    async def _abrupt_peer_loss_and_shutdown_cleanup(self, rsgi_version):
        control = asyncio.get_running_loop()
        entered, cleaned = asyncio.Event(), asyncio.Event()

        async def app(scope, protocol):
            receive, _, _ = await accepted_io(protocol, rsgi_version)
            control.call_soon_threadsafe(entered.set)
            try:
                await receive()
            except ProtocolClosed:
                pass
            finally:
                control.call_soon_threadsafe(cleaned.set)

        server = RSGIServer(app, port=0, rsgi_version=rsgi_version)
        await server.start()
        for shutdown in (False, True):
            entered.clear()
            cleaned.clear()
            r, w, head = await connect(server.address)
            try:
                self.assertIn(b"101", head)
                await asyncio.wait_for(entered.wait(), 3)
                if shutdown:
                    await asyncio.wait_for(server.shutdown(), 8)
                    self.assertEqual(await asyncio.wait_for(r.read(), 3), b"")
                else:
                    w.transport.abort()
                await asyncio.wait_for(cleaned.wait(), 3)
            finally:
                w.close()
                await w.wait_closed()
        await server.shutdown()

    async def test_handshake_and_message_limits(self):
        dispatched = []
        async def app(scope, protocol):
            dispatched.append(scope.proto)
            tx = await protocol.accept()
            with self.assertRaises(ProtocolError):
                await tx.send_bytes(b"x" * (1024 * 1024 + 1))
            with self.assertRaises(ProtocolError):
                await tx.send_str("é" * (1024 * 1024 // 2 + 1))
            await tx.send_str("bounded")
            await tx.receive()

        async with RSGIServer(app, port=0) as server:
            for wire in (HANDSHAKE.replace(KEY, b"garbage"),
                         HANDSHAKE.replace(b"Version: 13", b"Version: 12")):
                r, w, head = await connect(server.address, wire)
                self.assertIn(b"400", head)
                w.close()
                await w.wait_closed()
            self.assertEqual(dispatched, [])
            for wire, code in ((frame(1, b"bad", mask=False), 1002),
                               (frame(1, b"\xff"), 1007),
                               (b"\x82\xff" + struct.pack("!Q", 1024 * 1024 + 1) + b"mask", 1009)):
                r, w, head = await connect(server.address)
                try:
                    self.assertIn(b"101", head)
                    self.assertEqual(await read_frame(r), (1, b"bounded"))
                    w.write(wire)
                    await w.drain()
                    opcode, payload = await read_frame(r)
                    self.assertEqual(opcode, 8)
                    self.assertEqual(struct.unpack("!H", payload[:2])[0], code)
                finally:
                    w.close()
                    await w.wait_closed()

    async def test_application_errors_sanitized_and_close_is_synchronous(self):
        control = asyncio.get_running_loop()
        closing = asyncio.Event()
        release = threading.Event()

        async def app(scope, protocol):
            if scope.path == "/pre":
                raise ValueError("SECRET")
            tx = await protocol.accept()
            if scope.path == "/post":
                raise ValueError("SECRET")
            await tx.send_str("first")
            protocol.close(1000)
            protocol.close()
            control.call_soon_threadsafe(closing.set)
            while not release.is_set():
                try:
                    await asyncio.sleep(.01)
                except asyncio.CancelledError:
                    continue

        async with RSGIServer(app, port=0, max_tasks=1) as server:
            r, w, head = await connect(server.address, HANDSHAKE.replace(b"/socket", b"/pre"))
            self.assertIn(b"500", head)
            self.assertNotIn(b"SECRET", head)
            w.close()
            await w.wait_closed()
            r, w, head = await connect(server.address, HANDSHAKE.replace(b"/socket", b"/post"))
            self.assertIn(b"101", head)
            self.assertEqual(await read_frame(r), (8, struct.pack("!H", 1011)))
            w.write(frame(8))
            await w.drain()
            w.close()
            await w.wait_closed()
            async with asyncio.timeout(5):
                while True:
                    r, w, head = await connect(server.address)
                    if b"101" in head:
                        break
                    w.close()
                    await w.wait_closed()
                    await asyncio.sleep(.02)
            try:
                self.assertEqual(await read_frame(r), (1, b"first"))
                await asyncio.wait_for(closing.wait(), 3)
                self.assertEqual(await read_frame(r), (8, b""))
                self.assertIn(b"503", await request(server.address, GET))
                w.write(frame(8))
                await w.drain()
            finally:
                release.set()
                w.close()
                await w.wait_closed()

    async def test_rsgi_http_keeps_early_response_without_upload_duplex(self):
        async def app(scope, protocol):
            tx = protocol.response_stream(403, [])
            await tx.send_bytes(b"deny")
            with self.assertRaises(ProtocolError):
                await protocol()

        async with RSGIServer(app, port=0) as server:
            r, w = await asyncio.open_connection(*server.address)
            try:
                w.write(b"POST / HTTP/1.1\r\nHost: localhost\r\n"
                        b"Content-Length: 1024\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n")
                await w.drain()
                head = await asyncio.wait_for(r.readuntil(b"\r\n\r\n"), 3)
                self.assertTrue(head.startswith(b"HTTP/1.1 403"), head)
                self.assertNotIn(b"100 Continue", head)
                body = await asyncio.wait_for(r.read(), 5)
                self.assertIn(b"deny", body)
                self.assertTrue(body.endswith(b"0\r\n\r\n"), body)
            finally:
                w.close()
                await w.wait_closed()

    async def test_receive_progress_during_backpressured_write(self):
        for rsgi_version in ("1.6", "2.0"):
            with self.subTest(rsgi_version=rsgi_version):
                await self._receive_progress_during_backpressured_write(rsgi_version)

    async def _receive_progress_during_backpressured_write(self, rsgi_version):
        control = asyncio.get_running_loop()
        ready, peer_message, stopped = asyncio.Event(), asyncio.Event(), asyncio.Event()
        completed, pending = 0, None
        counter_lock = threading.Lock()
        payload = b"x" * (1024 * 1024)

        def sample():
            with counter_lock:
                return completed, pending

        async def app(scope, protocol):
            if scope.proto == "http":
                (protocol.write_bytes if rsgi_version == "2.0" else protocol.response_bytes)(200, [], b"recovered")
                return
            receive, send_bytes, _ = await accepted_io(protocol, rsgi_version)

            async def produce():
                nonlocal completed, pending
                for attempt in range(1, 33):
                    try:
                        async with asyncio.TaskGroup() as group:
                            write = group.create_task(send_bytes(payload))
                            # Let the send enter its native completion wait.
                            await asyncio.sleep(0)
                            if not write.done():
                                with counter_lock:
                                    pending = attempt
                                control.call_soon_threadsafe(ready.set)
                            await write
                    except BaseException:
                        with counter_lock:
                            pending = None
                        raise
                    else:
                        with counter_lock:
                            completed += 1
                            pending = None

            async def consume():
                msg = await receive()
                if msg.kind == 2 and msg.data == "while-writing":
                    control.call_soon_threadsafe(peer_message.set)
                await receive()

            try:
                async with asyncio.TaskGroup() as group:
                    group.create_task(produce())
                    group.create_task(consume())
            finally:
                control.call_soon_threadsafe(stopped.set)

        async with RSGIServer(app, port=0, max_tasks=1, rsgi_version=rsgi_version) as server:
            r, w = await small_receive_window(server.address)
            try:
                w.write(HANDSHAKE)
                await w.drain()
                head = await asyncio.wait_for(r.readuntil(b"\r\n\r\n"), 3)
                self.assertIn(b"101", head)
                w.transport.pause_reading()
                await asyncio.wait_for(ready.wait(), 3)
                stalled = await assert_pending_write_stalled(self, sample, 32, stopped.is_set)
                self.assertEqual(stalled[1], stalled[0] + 1)
                w.write(frame(1, b"while-writing"))
                await w.drain()
                await asyncio.wait_for(peer_message.wait(), 3)
                self.assertEqual(sample(), stalled)
                self.assertFalse(stopped.is_set())
                wire = await request(server.address, GET)
                self.assertEqual(int(wire.split(b" ", 2)[1]), 503)
                self.assertEqual(sample(), stalled)
            finally:
                w.transport.abort()
                await w.wait_closed()
            await asyncio.wait_for(stopped.wait(), 5)
            async with asyncio.timeout(5):
                while True:
                    wire = await request(server.address, GET)
                    status = int(wire.split(b" ", 2)[1])
                    if status == 200:
                        self.assertTrue(wire.endswith(b"recovered"))
                        break
                    self.assertEqual(status, 503)
                    await asyncio.sleep(0.02)

    async def test_two_worker_cpu_overlap_and_runnable_example(self):
        for rsgi_version in ("1.6", "2.0"):
            with self.subTest(rsgi_version=rsgi_version):
                await self._cpu_overlap_and_example(rsgi_version)

    async def _cpu_overlap_and_example(self, rsgi_version):
        barrier = threading.Barrier(2, timeout=5)
        async def app(scope, protocol):
            receive, _, send_str = await accepted_io(protocol, rsgi_version)
            await receive()
            barrier.wait()
            start, cpu_start = time.monotonic(), time.thread_time()
            value = 1
            while time.thread_time() - cpu_start < .25:
                for i in range(1000):
                    value = (value * 33 + i) & 0xffff
            await send_str(json.dumps([threading.get_ident(), start, time.monotonic(),
                                          time.thread_time() - cpu_start, value]))
            protocol.close()

        async with RSGIServer(app, workers=2, port=0, rsgi_version=rsgi_version) as server:
            async def client():
                r, w, head = await connect(server.address)
                try:
                    self.assertIn(b"101", head)
                    w.write(frame(1, b"go"))
                    await w.drain()
                    opcode, data = await read_frame(r)
                    self.assertEqual(opcode, 1)
                    self.assertEqual(await read_frame(r), (8, b""))
                    w.write(frame(8))
                    await w.drain()
                    return json.loads(data)
                finally:
                    w.close()
                    await w.wait_closed()
            records = await asyncio.gather(client(), client())
        self.assertEqual(len({r[0] for r in records}), 2)
        elapsed = max(r[2] for r in records) - min(r[1] for r in records)
        cpu = sum(r[3] for r in records)
        gil = getattr(sys, "_is_gil_enabled", lambda: True)()
        print(f"RSGI {rsgi_version} WebSocket CPU witness: gil={gil} elapsed={elapsed:.3f}s cpu={cpu:.3f}s ratio={cpu/elapsed:.3f}", flush=True)
        self.assertGreaterEqual(cpu, .5)
        if gil:
            self.assertLess(cpu / elapsed, 1.3)
        if sysconfig.get_config_var("Py_GIL_DISABLED"):
            self.assertFalse(gil)

        if rsgi_version == "2.0":
            from examples.rsgi2_app import create_server
        else:
            from examples.rsgi_websocket_app import create_server
        async with create_server(port=0) as server:
            r, w, head = await connect(server.address)
            try:
                self.assertIn(b"101", head)
                w.write(frame(1, b"hello"))
                await w.drain()
                self.assertEqual(await read_frame(r), (1, b"hello"))
            finally:
                w.close()
                await w.wait_closed()
