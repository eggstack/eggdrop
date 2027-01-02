"""WebSocket handshake and frame qualification on real loopback sockets."""
import asyncio
import base64
import hashlib
import json
import struct
import sys
import sysconfig
import threading
import time
import unittest

from eggdrop import Server, ThreadedServer, WSGIServer
from test_streaming import assert_pending_write_stalled, read_chunk, small_receive_window
from test_wire import request

KEY = b"dGhlIHNhbXBsZSBub25jZQ=="
HANDSHAKE = (b"GET /socket?q=%2F HTTP/1.1\r\nHost: localhost\r\n"
             b"Upgrade: websocket\r\nConnection: Upgrade\r\n"
             b"Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: " + KEY + b"\r\n"
             b"Sec-WebSocket-Protocol: chat, other\r\n\r\n")


def frame(opcode, payload=b"", *, fin=True, mask=True):
    first = opcode | (0x80 if fin else 0)
    marker = 0x80 if mask else 0
    size = len(payload)
    if size < 126:
        header = bytes([first, marker | size])
    elif size <= 65535:
        header = bytes([first, marker | 126]) + struct.pack("!H", size)
    else:
        header = bytes([first, marker | 127]) + struct.pack("!Q", size)
    if not mask:
        return header + payload
    key = b"\x01\x02\x03\x04"
    return header + key + bytes(b ^ key[i % 4] for i, b in enumerate(payload))


async def read_frame(reader):
    first, second = await asyncio.wait_for(reader.readexactly(2), 5)
    if second & 0x80:
        raise AssertionError("server frame masked")
    size = second & 127
    if size == 126:
        size, = struct.unpack("!H", await reader.readexactly(2))
    elif size == 127:
        size, = struct.unpack("!Q", await reader.readexactly(8))
    return first & 15, await asyncio.wait_for(reader.readexactly(size), 5)


async def connect(address, handshake=HANDSHAKE):
    reader, writer = await asyncio.open_connection(*address)
    writer.write(handshake)
    await writer.drain()
    response = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 5)
    return reader, writer, response


async def echo(scope, receive, send):
    assert (await receive())["type"] == "websocket.connect"
    await send({"type": "websocket.accept", "subprotocol": "chat",
                "headers": [(b"set-cookie", b"one=1"), (b"set-cookie", b"two=2")]})
    while True:
        event = await receive()
        if event["type"] == "websocket.disconnect":
            return
        await send({"type": "websocket.send", **{k: v for k, v in event.items() if k in ("text", "bytes")}})


class WebsocketTests(unittest.IsolatedAsyncioTestCase):
    async def test_handshake_fragmentation_binary_ping_close(self):
        seen = []
        async def app(scope, receive, send):
            seen.append(scope)
            await echo(scope, receive, send)
        async with Server(app, lifespan="off", port=0) as server:
            r, w, headers = await connect(server.address, HANDSHAKE + frame(1, b"first"))
            try:
                self.assertIn(b"101", headers)
                expected = base64.b64encode(hashlib.sha1(KEY + b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest())
                self.assertEqual(next(line.split(b": ", 1)[1] for line in headers.split(b"\r\n") if line.lower().startswith(b"sec-websocket-accept:")), expected)
                self.assertIn(b"sec-websocket-protocol: chat", headers.lower())
                self.assertIn(b"set-cookie: one=1", headers.lower())
                self.assertIn(b"set-cookie: two=2", headers.lower())
                self.assertEqual(await read_frame(r), (1, b"first"))
                w.write(frame(1, b"hel", fin=False) + frame(9, b"ping") + frame(0, b"lo"))
                await w.drain()
                self.assertEqual(await read_frame(r), (10, b"ping"))
                self.assertEqual(await read_frame(r), (1, b"hello"))
                payload = bytes(range(256)) * 300
                w.write(frame(2, payload))
                await w.drain()
                self.assertEqual(await read_frame(r), (2, payload))
                w.write(frame(8, struct.pack("!H", 1000) + b"bye"))
                await w.drain()
                self.assertEqual(await read_frame(r), (8, struct.pack("!H", 1000) + b"bye"))
            finally:
                w.close()
                await w.wait_closed()
        self.assertEqual(seen[0]["type"], "websocket")
        self.assertEqual(seen[0]["scheme"], "ws")
        self.assertEqual(seen[0]["path"], "/socket")
        self.assertEqual(seen[0]["query_string"], b"q=%2F")
        self.assertEqual(seen[0]["subprotocols"], ["chat", "other"])

    async def test_bad_handshakes_and_application_denial(self):
        seen = []
        async def app(scope, receive, send):
            seen.append(scope)
            await receive()
            await send({"type": "websocket.close"})
        async with Server(app, lifespan="off", port=0) as server:
            for wire in [
                HANDSHAKE.replace(KEY, b"garbage"),
                HANDSHAKE.replace(b"Version: 13", b"Version: 12"),
                HANDSHAKE.replace(b"Sec-WebSocket-Key: ", b"Sec-WebSocket-Key: " + KEY + b"\r\nSec-WebSocket-Key: "),
                HANDSHAKE.replace(b"chat, other", b"chat, chat"),
            ]:
                r, w, head = await connect(server.address, wire)
                self.assertIn(b"400", head)
                w.close()
                await w.wait_closed()
            self.assertEqual(seen, [])
            r, w, head = await connect(server.address)
            self.assertIn(b"403", head)
            w.close()
            await w.wait_closed()
        self.assertEqual(len(seen), 1)

    async def test_http_denial_stream_finishes_before_eof_without_upgrade_or_reuse(self):
        release = asyncio.Event()
        seen = []
        async def app(scope, receive, send):
            seen.append(scope["type"])
            self.assertEqual(scope["extensions"]["websocket.http.response"], {})
            self.assertEqual(await receive(), {"type": "websocket.connect"})
            await send({"type": "websocket.http.response.start", "status": 403,
                        "headers": [(b"content-type", b"text/plain"),
                                    (b"set-cookie", b"a=1"), (b"set-cookie", b"b=2")]})
            with self.assertRaises(RuntimeError):
                await send({"type": "websocket.accept"})
            seen.append("accept-rejected")
            await send({"type": "websocket.http.response.body", "body": b"first", "more_body": True})
            await release.wait()
            await send({"type": "websocket.http.response.body", "body": b"x" * (300 * 1024)})
            with self.assertRaises(OSError):
                await send({"type": "websocket.accept"})
            seen.append("late-accept-rejected")
        async with Server(app, lifespan="off", port=0) as server:
            r, w, head = await connect(server.address, HANDSHAKE + b"GET /next HTTP/1.1\r\nHost: localhost\r\n\r\n")
            try:
                self.assertIn(b"403", head)
                self.assertNotIn(b"sec-websocket-accept", head.lower())
                self.assertIn(b"set-cookie: a=1", head.lower())
                self.assertIn(b"set-cookie: b=2", head.lower())
                self.assertEqual(await read_chunk(r), b"first")
                release.set()
                chunks = []
                while chunk := await read_chunk(r):
                    chunks.append(chunk)
                self.assertEqual(b"".join(chunks), b"x" * (300 * 1024))
                self.assertEqual(await asyncio.wait_for(r.read(), 5), b"")
            finally:
                release.set()
                w.close()
                await w.wait_closed()
        self.assertEqual(seen, ["websocket", "accept-rejected", "late-accept-rejected"])

    async def test_http_denial_buffered_both_owners_and_invalid_framing(self):
        for owner in (Server, ThreadedServer):
            for headers, invalid in (
                ([(b"content-length", b"3")], False),
                ([(b"content-length", b"9")], True),
                ([(b"connection", b"upgrade")], True),
                ([(b"content-length", b"3"), (b"content-length", b"3")], True),
            ):
                async def app(scope, receive, send):
                    await receive()
                    await send({"type": "websocket.http.response.start", "status": 401,
                                "headers": headers})
                    await send({"type": "websocket.http.response.body", "body": b"bad"})
                async with owner(app, lifespan="off", port=0) as server:
                    r, w, head = await connect(server.address)
                    try:
                        body = await asyncio.wait_for(r.read(), 5)
                        self.assertNotIn(b"sec-websocket-accept", head.lower())
                        if invalid:
                            self.assertIn(b"500", head)
                            self.assertNotIn(b"bad", body)
                        else:
                            self.assertIn(b"401", head)
                            self.assertEqual(body, b"bad")
                    finally:
                        w.close()
                        await w.wait_closed()

    async def test_http_denial_incomplete_stream_does_not_forge_eof(self):
        release = asyncio.Event()
        async def app(scope, receive, send):
            await receive()
            await send({"type": "websocket.http.response.start", "status": 429})
            await send({"type": "websocket.http.response.body", "body": b"first", "more_body": True})
            await release.wait()
        async with Server(app, lifespan="off", port=0) as server:
            r, w, head = await connect(server.address)
            try:
                self.assertIn(b"429", head)
                self.assertEqual(await read_chunk(r), b"first")
                release.set()
                self.assertEqual(await asyncio.wait_for(r.read(), 5), b"")
            finally:
                release.set()
                w.close()
                await w.wait_closed()

    async def test_close_reason_and_disconnect_capacity(self):
        seen = []
        entered = asyncio.Event()
        release = asyncio.Event()
        async def app(scope, receive, send):
            await receive()
            await send({"type": "websocket.accept"})
            entered.set()
            try:
                seen.append(await receive())
            finally:
                await release.wait()
        async with Server(app, lifespan="off", port=0, max_tasks=1) as server:
            r, w, head = await connect(server.address)
            self.assertIn(b"101", head)
            await asyncio.wait_for(entered.wait(), 3)
            w.write(frame(8, struct.pack("!H", 1001) + b"leaving"))
            await w.drain()
            self.assertEqual(await read_frame(r), (8, struct.pack("!H", 1001) + b"leaving"))
            async with asyncio.timeout(3):
                while not seen:
                    await asyncio.sleep(0.01)
            self.assertEqual(seen, [{"type": "websocket.disconnect", "code": 1001, "reason": "leaving"}])
            r2, w2, denied = await connect(server.address)
            self.assertIn(b"503", denied)
            w2.close()
            await w2.wait_closed()
            release.set()
            async with asyncio.timeout(5):
                while server._tasks:
                    await asyncio.sleep(0.01)
            r3, w3, recovered = await connect(server.address)
            self.assertIn(b"101", recovered)
            w3.close()
            await w3.wait_closed()
            w.close()
            await w.wait_closed()

    async def test_unmasked_invalid_utf8_and_oversize(self):
        async with Server(echo, lifespan="off", port=0) as server:
            for wire, code in [
                (frame(1, b"bad", mask=False), 1002),
                (frame(1, b"\xff"), 1007),
                (b"\x82\xff" + struct.pack("!Q", 1024 * 1024 + 1) + b"mask", 1009),
            ]:
                r, w, head = await connect(server.address)
                self.assertIn(b"101", head)
                try:
                    w.write(wire)
                    await w.drain()
                    opcode, payload = await read_frame(r)
                    self.assertEqual(opcode, 8)
                    self.assertEqual(struct.unpack("!H", payload[:2])[0], code)
                finally:
                    w.close()
                    await w.wait_closed()

    async def test_threaded_starlette_and_application_close(self):
        from starlette.applications import Starlette
        from starlette.routing import WebSocketRoute

        async def endpoint(websocket):
            await websocket.accept(subprotocol="chat")
            await websocket.send_text(await websocket.receive_text())
            await websocket.close(code=1000, reason="finished")
        app = Starlette(routes=[WebSocketRoute("/socket", endpoint)])
        async with ThreadedServer(app, port=0, workers=2, lifespan="off") as server:
            async def client():
                r, w, head = await connect(server.address)
                try:
                    self.assertIn(b"101", head)
                    w.write(frame(1, b"starlette"))
                    await w.drain()
                    self.assertEqual(await read_frame(r), (1, b"starlette"))
                    self.assertEqual(await read_frame(r), (8, struct.pack("!H", 1000) + b"finished"))
                finally:
                    w.close()
                    await w.wait_closed()
            await asyncio.gather(client(), client())
        if sysconfig.get_config_var("Py_GIL_DISABLED"):
            self.assertFalse(sys._is_gil_enabled())

    async def test_wsgi_does_not_negotiate_websocket(self):
        def wsgi(env, start):
            start("200 OK", [])
            return [b"HTTP"]
        async with WSGIServer(wsgi, port=0) as server:
            r, w, head = await connect(server.address)
            self.assertNotIn(b"101 Switching Protocols", head)
            w.close()
            await w.wait_closed()

    async def test_concurrent_receive_while_write_backpressured(self):
        started = asyncio.Event()
        peer_message = asyncio.Event()
        stopped = asyncio.Event()
        completed, pending = 0, None
        payload = b"x" * (1024 * 1024)

        def sample():
            return completed, pending

        async def app(scope, receive, send):
            await receive()
            await send({"type": "websocket.accept"})

            async def produce():
                nonlocal completed, pending
                for attempt in range(1, 33):
                    pending = attempt
                    started.set()
                    try:
                        await send({"type": "websocket.send", "bytes": payload})
                    except BaseException:
                        pending = None
                        raise
                    else:
                        completed += 1
                        pending = None

            async def consume():
                event = await receive()
                self.assertEqual(event, {"type": "websocket.receive", "text": "while-writing"})
                peer_message.set()
                await receive()

            try:
                async with asyncio.TaskGroup() as group:
                    group.create_task(produce())
                    group.create_task(consume())
            finally:
                stopped.set()

        async with Server(app, lifespan="off", port=0) as server:
            r, w = await small_receive_window(server.address)
            try:
                w.write(HANDSHAKE)
                await w.drain()
                head = await asyncio.wait_for(r.readuntil(b"\r\n\r\n"), 3)
                self.assertIn(b"101", head)
                w.transport.pause_reading()
                await asyncio.wait_for(started.wait(), 3)
                stalled = await assert_pending_write_stalled(self, sample, 32, stopped.is_set)
                self.assertEqual(stalled[1], stalled[0] + 1)
                w.write(frame(1, b"while-writing"))
                await w.drain()
                await asyncio.wait_for(peer_message.wait(), 3)
                self.assertEqual(sample(), stalled)
                self.assertFalse(stopped.is_set())
            finally:
                w.transport.abort()
                await w.wait_closed()
            await asyncio.wait_for(stopped.wait(), 5)

    async def test_idle_peer_loss_cancels_uncooperative_cleanup(self):
        entered = asyncio.Event()
        cleaning = asyncio.Event()
        release = asyncio.Event()
        async def app(scope, receive, send):
            await receive()
            await send({"type": "websocket.accept"})
            entered.set()
            try:
                await asyncio.Event().wait()
            finally:
                cleaning.set()
                await release.wait()
        async with Server(app, lifespan="off", port=0, max_tasks=1) as server:
            r, w, head = await connect(server.address)
            self.assertIn(b"101", head)
            await asyncio.wait_for(entered.wait(), 3)
            w.close()
            await w.wait_closed()
            try:
                await asyncio.wait_for(cleaning.wait(), 3)
                r2, w2, denied = await connect(server.address)
                self.assertIn(b"503", denied)
                w2.close()
                await w2.wait_closed()
            finally:
                release.set()

    async def test_invalid_accept_and_application_failure(self):
        async def app(scope, receive, send):
            await receive()
            if scope["path"] == "/bad":
                await send({"type": "websocket.accept", "subprotocol": "unoffered"})
            else:
                await send({"type": "websocket.accept"})
                raise ValueError("SECRET-DO-NOT-REFLECT")
        async with Server(app, lifespan="off", port=0) as server:
            r, w, head = await connect(server.address, HANDSHAKE.replace(b"/socket", b"/bad"))
            self.assertIn(b"500", head)
            self.assertNotIn(b"SECRET", head)
            w.close()
            await w.wait_closed()
            r, w, head = await connect(server.address)
            self.assertIn(b"101", head)
            self.assertEqual(await read_frame(r), (8, struct.pack("!H", 1011)))
            w.close()
            await w.wait_closed()

    async def test_runnable_example(self):
        from examples.websocket_app import create_server
        async with create_server(port=0) as server:
            wire = await request(server.address,
                                 b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            self.assertIn(b"Connect a WebSocket to /socket", wire)
            r, w, head = await connect(server.address, HANDSHAKE.replace(b"/socket", b"/denied"))
            try:
                self.assertIn(b"403", head)
                self.assertEqual(await asyncio.wait_for(r.read(), 5), b"Access denied")
            finally:
                w.close()
                await w.wait_closed()
            r, w, head = await connect(server.address)
            try:
                self.assertIn(b"101", head)
                w.write(frame(1, b"example"))
                await w.drain()
                self.assertEqual(await read_frame(r), (1, b"example"))
            finally:
                w.close()
                await w.wait_closed()

    async def test_two_websocket_worker_cpu_overlap(self):
        barrier = threading.Barrier(2, timeout=5)

        async def app(scope, receive, send):
            await receive()
            await send({"type": "websocket.accept"})
            await receive()
            barrier.wait()
            start, cpu_start = time.monotonic(), time.thread_time()
            value = 1
            while time.thread_time() - cpu_start < 0.25:
                for i in range(1000):
                    value = (value * 33 + i) & 0xffff
            record = [threading.get_ident(), start, time.monotonic(),
                      time.thread_time() - cpu_start, value]
            await send({"type": "websocket.send", "text": json.dumps(record)})
            await send({"type": "websocket.close", "code": 1000})

        async with ThreadedServer(app, workers=2, port=0, lifespan="off") as server:
            async def client():
                r, w, head = await connect(server.address)
                try:
                    self.assertIn(b"101", head)
                    w.write(frame(1, b"go"))
                    await w.drain()
                    opcode, data = await read_frame(r)
                    self.assertEqual(opcode, 1)
                    self.assertEqual(await read_frame(r), (8, struct.pack("!H", 1000)))
                    w.write(frame(8, struct.pack("!H", 1000)))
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
        print(f"WebSocket CPU witness: gil={gil} elapsed={elapsed:.3f}s cpu={cpu:.3f}s ratio={cpu/elapsed:.3f}", flush=True)
        self.assertGreaterEqual(cpu, 0.5)
        if gil:
            self.assertLess(cpu / elapsed, 1.3)
        if sysconfig.get_config_var("Py_GIL_DISABLED"):
            self.assertFalse(gil)

    async def test_shutdown_closes_live_websocket(self):
        entered = asyncio.Event()
        cleaned = asyncio.Event()

        async def app(scope, receive, send):
            await receive()
            await send({"type": "websocket.accept"})
            entered.set()
            try:
                await asyncio.Event().wait()
            finally:
                cleaned.set()

        server = Server(app, lifespan="off", port=0)
        await server.start()
        r, w, head = await connect(server.address)
        try:
            self.assertIn(b"101", head)
            await asyncio.wait_for(entered.wait(), 3)
            await asyncio.wait_for(server.shutdown(), 8)
            await asyncio.wait_for(cleaned.wait(), 3)
            self.assertEqual(await asyncio.wait_for(r.read(), 3), b"")
        finally:
            w.close()
            await w.wait_closed()
            await server.shutdown()
