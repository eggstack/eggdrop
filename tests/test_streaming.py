"""Installed native response-stream witnesses over actual H1 sockets."""
import asyncio
import socket
import unittest

from eggdrop import Server
from test_wire import request

GET = b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"


async def read_chunk(reader):
    line = await asyncio.wait_for(reader.readline(), 3)
    if not line:
        raise EOFError("stream ended before terminal chunk")
    length = int(line.split(b";", 1)[0], 16)
    if length:
        data = await asyncio.wait_for(reader.readexactly(length), 3)
        assert await reader.readexactly(2) == b"\r\n"
        return data
    assert await reader.readline() == b"\r\n"
    return b""


async def small_receive_window(address):
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 8192)
        sock.setblocking(False)
        await asyncio.get_running_loop().sock_connect(sock, address)
        return await asyncio.open_connection(sock=sock, limit=4096)
    except BaseException:
        sock.close()
        raise


async def assert_stalled(test, sample, total, finished):
    # Socket buffers and scheduling differ across platforms. Observe a
    # sustained plateau instead of assuming the first sample has stalled.
    loop = asyncio.get_running_loop()
    stalled = sample()
    unchanged_since = loop.time()
    async with asyncio.timeout(5):
        while loop.time() - unchanged_since < 0.75:
            await asyncio.sleep(0.05)
            current = sample()
            test.assertLess(current, total)
            test.assertFalse(finished())
            if current != stalled:
                stalled = current
                unchanged_since = loop.time()
    test.assertEqual(sample(), stalled)
    test.assertGreater(stalled, 0)
    test.assertLess(stalled, total)
    test.assertFalse(finished())


async def assert_pending_write_stalled(test, sample, total, finished):
    # A small receive window may stall the first complete message.
    loop = asyncio.get_running_loop()
    plateau = None
    unchanged_since = loop.time()
    async with asyncio.timeout(5):
        while True:
            current = sample()
            completed, pending = current
            test.assertLess(completed, total)
            test.assertFalse(finished())
            if pending != completed + 1:
                plateau = None
            elif current != plateau:
                plateau = current
                unchanged_since = loop.time()
            elif loop.time() - unchanged_since >= 0.75:
                test.assertEqual(sample(), plateau)
                return plateau
            await asyncio.sleep(0.05)


class StreamTest(unittest.IsolatedAsyncioTestCase):
    async def test_first_chunk_arrives_before_app_return_and_large_body(self):
        release = asyncio.Event()
        finished = asyncio.Event()
        payload = b"x" * (2 * 1024 * 1024 + 17)

        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 200})
            await send({"type": "http.response.body", "body": b"early", "more_body": True})
            await release.wait()
            await send({"type": "http.response.body", "body": payload})
            finished.set()

        async with Server(app, lifespan="off", port=0) as server:
            reader, writer = await asyncio.open_connection(*server.address)
            try:
                writer.write(GET)
                await writer.drain()
                head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 3)
                self.assertIn(b"transfer-encoding: chunked", head.lower())
                self.assertEqual(await read_chunk(reader), b"early")
                self.assertFalse(finished.is_set())
                release.set()
                chunks = []
                while chunk := await read_chunk(reader):
                    chunks.append(chunk)
                self.assertEqual(b"".join(chunks), payload)
                self.assertTrue(finished.is_set())
            finally:
                release.set()
                writer.close()
                await writer.wait_closed()

    async def test_post_commit_failure_truncates_without_second_response(self):
        fail_now = asyncio.Event()

        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 200})
            await send({"type": "http.response.body", "body": b"first", "more_body": True})
            await fail_now.wait()
            raise RuntimeError("SECRET-DO-NOT-REFLECT")

        async with Server(app, lifespan="off", port=0) as server:
            reader, writer = await asyncio.open_connection(*server.address)
            try:
                writer.write(GET)
                await writer.drain()
                head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 3)
                self.assertIn(b"200", head)
                self.assertEqual(await read_chunk(reader), b"first")
                fail_now.set()
                tail = await asyncio.wait_for(reader.read(), 5)
                self.assertEqual(tail, b"", "failed committed stream must not emit a terminal chunk or second response")
            finally:
                fail_now.set()
                writer.close()
                await writer.wait_closed()

    async def test_slow_reader_backpressure_disconnect_and_recovery(self):
        sent = 0
        started = asyncio.Event()
        cleaning = asyncio.Event()
        release_cleanup = asyncio.Event()
        stopped = asyncio.Event()
        total = 512  # 32 MiB; only one 64 KiB application chunk is retained.
        piece = b"x" * 65536

        async def app(scope, receive, send):
            nonlocal sent
            await send({"type": "http.response.start", "status": 200})
            if scope["path"] == "/slow":
                try:
                    for _ in range(total):
                        await send({"type": "http.response.body", "body": piece, "more_body": True})
                        sent += 1
                        started.set()
                    await send({"type": "http.response.body"})
                finally:
                    cleaning.set()
                    while not release_cleanup.is_set():
                        try:
                            await release_cleanup.wait()
                        except asyncio.CancelledError:
                            continue
                    stopped.set()
            else:
                await send({"type": "http.response.body", "body": b"ok"})

        async with Server(app, lifespan="off", port=0, max_tasks=1) as server:
            reader, writer = await small_receive_window(server.address)
            try:
                try:
                    writer.transport.pause_reading()
                    writer.write(GET.replace(b"GET / ", b"GET /slow "))
                    await writer.drain()
                    await asyncio.wait_for(started.wait(), 3)
                    await assert_stalled(self, lambda: sent, total, cleaning.is_set)
                finally:
                    writer.transport.abort()
                await asyncio.wait_for(cleaning.wait(), 5)
                refused = await request(server.address, GET)
                self.assertIn(b"503", refused)
            finally:
                release_cleanup.set()
            await asyncio.wait_for(stopped.wait(), 5)
            await asyncio.wait_for(asyncio.gather(*tuple(server._tasks)), 3)
            reply = await request(server.address, GET)
            self.assertIn(b"200", reply)
            self.assertTrue(reply.endswith(b"ok"))

    async def test_known_stream_content_length(self):
        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 200,
                        "headers": [(b"content-length", b"6")]})
            await send({"type": "http.response.body", "body": b"abc", "more_body": True})
            await send({"type": "http.response.body", "body": b"def"})

        async with Server(app, lifespan="off", port=0) as server:
            wire = await request(server.address, GET)
        head, body = wire.split(b"\r\n\r\n", 1)
        self.assertIn(b"content-length: 6", head.lower())
        self.assertEqual(body, b"abcdef")

    async def test_abort_before_first_body_is_sanitized_500(self):
        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 200})
            raise RuntimeError("secret")
        async with Server(app, lifespan="off", port=0) as server:
            wire = await request(server.address, GET)
        self.assertIn(b"500", wire)
        self.assertNotIn(b"secret", wire)

    async def test_known_length_underflow_does_not_forge_completion(self):
        finish = asyncio.Event()

        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 200,
                        "headers": [(b"content-length", b"6")]})
            await send({"type": "http.response.body", "body": b"abc", "more_body": True})
            await finish.wait()
            await send({"type": "http.response.body"})

        async with Server(app, lifespan="off", port=0) as server:
            reader, writer = await asyncio.open_connection(*server.address)
            try:
                writer.write(GET)
                await writer.drain()
                head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 3)
                self.assertIn(b"content-length: 6", head.lower())
                self.assertEqual(await asyncio.wait_for(reader.readexactly(3), 3), b"abc")
                finish.set()
                self.assertEqual(await asyncio.wait_for(reader.read(), 3), b"")
            finally:
                finish.set()
                writer.close()
                await writer.wait_closed()

    async def test_immediate_length_underflow_cannot_pad_or_retry(self):
        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 200,
                        "headers": [(b"content-length", b"6")]})
            await send({"type": "http.response.body", "body": b"abc", "more_body": True})
            await send({"type": "http.response.body"})

        async with Server(app, lifespan="off", port=0) as server:
            wire = await request(server.address, GET)
        if b"\r\n\r\n" in wire:
            head, body = wire.split(b"\r\n\r\n", 1)
            self.assertIn(b"content-length: 6", head.lower())
            self.assertTrue(b"abc".startswith(body))
        else:
            self.assertEqual(wire, b"")

    async def test_early_stream_does_not_invent_disconnect(self):
        receiving = asyncio.Event()
        release = asyncio.Event()
        seen = []

        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 200})
            await send({"type": "http.response.body", "body": b"first", "more_body": True})
            await receiving.wait()
            self.assertEqual(await receive(), {"type": "http.request", "body": b"", "more_body": False})
            monitor = asyncio.create_task(receive())
            try:
                await release.wait()
                if monitor.done():
                    raise RuntimeError("false early disconnect")
                await send({"type": "http.response.body", "body": b"second"})
                seen.append(await monitor)
            finally:
                monitor.cancel()
                await asyncio.gather(monitor, return_exceptions=True)

        async with Server(app, lifespan="off", port=0) as server:
            reader, writer = await asyncio.open_connection(*server.address)
            try:
                writer.write(GET)
                await writer.drain()
                self.assertIn(b"200", await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 3))
                self.assertEqual(await read_chunk(reader), b"first")
                receiving.set()
                await asyncio.sleep(0.1)
                release.set()
                self.assertEqual(await read_chunk(reader), b"second")
                self.assertEqual(await read_chunk(reader), b"")
                await asyncio.wait_for(asyncio.gather(*tuple(server._tasks)), 3)
                self.assertEqual(seen, [{"type": "http.disconnect"}])
            finally:
                receiving.set()
                release.set()
                writer.close()
                await writer.wait_closed()
