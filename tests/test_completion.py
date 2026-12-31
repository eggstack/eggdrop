"""Framework response completion must not wait on background app work."""
import asyncio
import unittest

from eggdrop import Server
try:
    from starlette.background import BackgroundTask
    from starlette.responses import Response, StreamingResponse
    HAS_STARLETTE = True
except ImportError:
    HAS_STARLETTE = False
from test_streaming import read_chunk
from test_wire import request
from test_websocket import connect

GET = b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n"
GET_CLOSE = b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"


@unittest.skipUnless(HAS_STARLETTE, "install requirements-framework.txt")
class CompletionTest(unittest.IsolatedAsyncioTestCase):
    async def check_background(self, mode):
        entered = asyncio.Event()
        release = asyncio.Event()
        completed = asyncio.Event()
        calls = 0
        cancellations = 0

        async def background():
            nonlocal calls, cancellations
            calls += 1
            entered.set()
            try:
                await release.wait()
                completed.set()
            except asyncio.CancelledError:
                cancellations += 1
                raise

        async def chunks():
            yield b"first"
            yield b"second"

        async def app(scope, receive, send):
            if scope["path"] == "/health":
                await Response(b"ok")(scope, receive, send)
                return
            background_task = BackgroundTask(background)
            if mode == "buffered":
                response = Response(b"firstsecond", background=background_task)
            else:
                headers = {"content-length": "11"} if mode == "known" else None
                response = StreamingResponse(chunks(), headers=headers, background=background_task)
            await response(scope, receive, send)

        async with Server(app, lifespan="off", port=0, max_tasks=1) as server:
            reader, writer = await asyncio.open_connection(*server.address)
            try:
                writer.write(GET)
                await writer.drain()
                head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 2)
                self.assertIn(b"200", head)
                if mode == "chunked":
                    self.assertIn(b"transfer-encoding: chunked", head.lower())
                    chunks_seen = []
                    while chunk := await read_chunk(reader):
                        chunks_seen.append(chunk)
                    body = b"".join(chunks_seen)
                else:
                    self.assertIn(b"content-length: 11", head.lower())
                    body = await asyncio.wait_for(reader.readexactly(11), 2)
                self.assertEqual(body, b"firstsecond")
                await asyncio.wait_for(entered.wait(), 2)
                self.assertFalse(completed.is_set())
                held = server.admission
                self.assertEqual((held.capacity, held.available, held.owned), (1, 0, 1))
                self.assertEqual((held.http_admitted, held.http_rejected), (1, 0))
                refused = await request(server.address, GET_CLOSE)
                self.assertIn(b"503", refused)
                ws_reader, ws_writer, denied = await connect(server.address)
                try:
                    self.assertIn(b"503", denied)
                finally:
                    ws_writer.close()
                    await ws_writer.wait_closed()
                blocked = server.admission
                self.assertEqual((blocked.owned, blocked.http_admitted, blocked.http_rejected,
                                  blocked.websocket_admitted, blocked.websocket_rejected),
                                 (1, 1, 1, 0, 1))
                release.set()
                await asyncio.wait_for(completed.wait(), 2)
                await asyncio.wait_for(asyncio.gather(*tuple(server._tasks)), 3)
                drained = server.admission
                self.assertEqual((drained.available, drained.owned, drained.http_rejected,
                                  drained.websocket_rejected), (1, 0, 1, 1))
                reply = await request(server.address, GET_CLOSE)
                self.assertIn(b"200", reply)
                self.assertTrue(reply.endswith(b"ok"))
            finally:
                release.set()
                writer.close()
                await writer.wait_closed()
        self.assertEqual(calls, 1)
        self.assertEqual(cancellations, 0)

    async def test_buffered_background(self):
        await self.check_background("buffered")

    async def test_chunked_background(self):
        await self.check_background("chunked")

    async def test_known_length_background(self):
        await self.check_background("known")

    async def test_receive_after_terminal_body_and_late_error(self):
        received = asyncio.Event()
        release = asyncio.Event()
        completed = asyncio.Event()

        async def app(scope, receive, send):
            if scope["path"] == "/health":
                await Response(b"ok")(scope, receive, send)
                return
            await receive()
            receive_waiting = asyncio.Event()

            async def second_receive():
                receive_waiting.set()
                return await receive()

            pending_receive = asyncio.create_task(second_receive())
            await receive_waiting.wait()
            self.assertFalse(pending_receive.done())
            await send({"type": "http.response.start", "status": 200})
            await send({"type": "http.response.body", "body": b"final"})
            self.assertEqual(await asyncio.wait_for(pending_receive, 1), {"type": "http.disconnect"})
            self.assertEqual(await receive(), {"type": "http.disconnect"})
            received.set()
            await release.wait()
            completed.set()
            raise RuntimeError("SECRET-LATE-ERROR")

        async with Server(app, lifespan="off", port=0, max_tasks=1) as server:
            reader, writer = await asyncio.open_connection(*server.address)
            try:
                writer.write(GET)
                await writer.drain()
                head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 2)
                self.assertIn(b"200", head)
                self.assertEqual(await reader.readexactly(5), b"final")
                await asyncio.wait_for(received.wait(), 2)
                release.set()
                await asyncio.wait_for(completed.wait(), 2)
                await asyncio.wait_for(asyncio.gather(*tuple(server._tasks)), 3)
                # Same connection must still have the next response boundary,
                # not a second error response from the completed app.
                writer.write(GET_CLOSE)
                await writer.drain()
                tail = await asyncio.wait_for(reader.read(), 3)
                self.assertTrue(tail.startswith(b"HTTP/1.1 200"), tail)
                self.assertNotIn(b"SECRET-LATE-ERROR", tail)
                self.assertTrue(tail.endswith(b"ok"))
            finally:
                release.set()
                writer.close()
                await writer.wait_closed()

    async def test_known_length_early_peer_abort_still_cancels(self):
        waiting = asyncio.Event()
        cleaned = asyncio.Event()

        async def app(scope, receive, send):
            if scope["path"] == "/health":
                await Response(b"ok")(scope, receive, send)
                return
            try:
                await send({"type": "http.response.start", "status": 200,
                            "headers": [(b"content-length", b"100")]})
                await send({"type": "http.response.body", "body": b"first", "more_body": True})
                waiting.set()
                await asyncio.Event().wait()
            finally:
                cleaned.set()

        async with Server(app, lifespan="off", port=0, max_tasks=1) as server:
            reader, writer = await asyncio.open_connection(*server.address)
            try:
                writer.write(GET)
                await writer.drain()
                head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 2)
                self.assertIn(b"content-length: 100", head.lower())
                self.assertEqual(await asyncio.wait_for(reader.readexactly(5), 2), b"first")
                await asyncio.wait_for(waiting.wait(), 2)
                self.assertFalse(cleaned.is_set())
            finally:
                writer.transport.abort()
            await asyncio.wait_for(cleaned.wait(), 3)
            await asyncio.wait_for(asyncio.gather(*tuple(server._tasks)), 3)
            reply = await request(server.address, GET_CLOSE)
            self.assertIn(b"200", reply)

    async def test_saved_send_closure_does_not_hold_admission(self):
        saved = []

        async def app(scope, receive, send):
            saved.append(send)
            await send({"type": "http.response.start", "status": 200})
            await send({"type": "http.response.body", "body": b"ok"})

        async with Server(app, lifespan="off", port=0, max_tasks=1) as server:
            first = await request(server.address, GET_CLOSE)
            self.assertIn(b"200", first)
            await asyncio.wait_for(asyncio.gather(*tuple(server._tasks)), 3)
            self.assertEqual(len(saved), 1)
            with self.assertRaises(OSError):
                await saved[0]({"type": "http.response.body", "body": b"late"})
            second = await request(server.address, GET_CLOSE)
            self.assertIn(b"200", second)
            self.assertTrue(second.endswith(b"ok"))
            self.assertEqual(len(saved), 2)

    async def test_declared_length_overrun_never_writes_extra_bytes(self):
        exceed = asyncio.Event()

        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 200,
                        "headers": [(b"content-length", b"6")]})
            await send({"type": "http.response.body", "body": b"abc", "more_body": True})
            await exceed.wait()
            await send({"type": "http.response.body", "body": b"1234"})

        async with Server(app, lifespan="off", port=0) as server:
            reader, writer = await asyncio.open_connection(*server.address)
            try:
                writer.write(GET)
                await writer.drain()
                head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 2)
                self.assertIn(b"content-length: 6", head.lower())
                self.assertEqual(await reader.readexactly(3), b"abc")
                exceed.set()
                self.assertEqual(await asyncio.wait_for(reader.read(), 3), b"")
            finally:
                exceed.set()
                writer.close()
                await writer.wait_closed()
