"""ASGI response commitment with an independently paced request upload."""
import asyncio
import unittest

from eggdrop import Server, ThreadedServer
from test_streaming import read_chunk
from test_request_streaming import read_head, GET, send_reply
from test_wire import request


class DuplexTest(unittest.IsolatedAsyncioTestCase):
    async def exercise(self, server_type, *, pending_first, chunked):
        seen = bytearray()

        async def app(scope, receive, send):
            if scope["path"] == "/health":
                await send_reply(send)
                return
            first = await receive()
            seen.extend(first["body"])
            self.assertEqual(first["type"], "http.request")
            self.assertTrue(first["more_body"])
            pending = None
            if pending_first:
                pending = asyncio.create_task(receive())
                await asyncio.sleep(0)
            await send({"type": "http.response.start", "status": 200})
            await send({"type": "http.response.body", "body": b"ready", "more_body": True})
            try:
                while True:
                    if pending is not None:
                        event, pending = await pending, None
                    else:
                        event = await receive()
                    self.assertEqual(event["type"], "http.request")
                    seen.extend(event["body"])
                    if not event["more_body"]:
                        break
                await send({"type": "http.response.body", "body": bytes(seen)})
            finally:
                if pending is not None:
                    pending.cancel()
                    await asyncio.gather(pending, return_exceptions=True)

        async with server_type(app, port=0, lifespan="off") as server:
            reader, writer = await asyncio.open_connection(*server.address)
            try:
                framing = b"Transfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n" if chunked else b"Content-Length: 6\r\n\r\nabc"
                writer.write(b"POST / HTTP/1.1\r\nHost: localhost\r\n" + framing)
                await writer.drain()
                self.assertIn(b"200", await read_head(reader))
                self.assertEqual(await read_chunk(reader), b"ready")
                self.assertEqual(seen, b"abc")
                writer.write(b"3\r\ndef\r\n0\r\n\r\n" if chunked else b"def")
                await writer.drain()
                self.assertEqual(await read_chunk(reader), b"abcdef")
                self.assertEqual(await read_chunk(reader), b"")
                writer.write(GET)
                await writer.drain()
                self.assertIn(b"200", await asyncio.wait_for(reader.read(), 3))
            finally:
                writer.close()
                await writer.wait_closed()

    async def test_fixed_upload_after_response_commit(self):
        await self.exercise(Server, pending_first=False, chunked=False)

    async def test_pending_read_survives_commit_and_chunked_upload(self):
        await self.exercise(Server, pending_first=True, chunked=True)

    async def test_threaded_server(self):
        await self.exercise(ThreadedServer, pending_first=True, chunked=False)

    async def test_streaming_rejection_does_not_send_continue(self):
        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 403})
            await send({"type": "http.response.body", "body": b"denied", "more_body": True})
            await send({"type": "http.response.body", "body": b""})

        async with Server(app, port=0, lifespan="off") as server:
            reader, writer = await asyncio.open_connection(*server.address)
            try:
                writer.write(b"POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 20\r\nExpect: 100-continue\r\n\r\n")
                await writer.drain()
                head = await read_head(reader)
                self.assertIn(b"403", head)
                self.assertNotIn(b"100 Continue", head)
                self.assertEqual(await read_chunk(reader), b"denied")
                self.assertEqual(await read_chunk(reader), b"")
                self.assertEqual(await asyncio.wait_for(reader.read(), 3), b"")
            finally:
                writer.close()
                await writer.wait_closed()

    async def test_deferred_upload_limit_truncates_committed_response(self):
        seen = 0
        eof = False

        async def app(scope, receive, send):
            nonlocal seen, eof
            if scope["path"] == "/health":
                await send_reply(send)
                return
            await send({"type": "http.response.start", "status": 200})
            await send({"type": "http.response.body", "body": b"ready", "more_body": True})
            while True:
                event = await receive()
                if event["type"] == "http.disconnect":
                    return
                seen += len(event["body"])
                if not event["more_body"]:
                    eof = True
                    break
            await send({"type": "http.response.body", "body": b"finished"})

        async with Server(app, port=0, lifespan="off", max_tasks=1) as server:
            reader, writer = await asyncio.open_connection(*server.address)
            try:
                writer.write(b"POST / HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n")
                await writer.drain()
                self.assertIn(b"200", await read_head(reader))
                self.assertEqual(await read_chunk(reader), b"ready")
                for _ in range(17):
                    writer.write(b"10000\r\n" + b"x"*65536 + b"\r\n")
                writer.write(b"0\r\n\r\n")
                await writer.drain()
                self.assertEqual(await asyncio.wait_for(reader.read(), 3), b"")
                await asyncio.wait_for(asyncio.gather(*tuple(server._tasks)), 3)
                self.assertLessEqual(seen, 1048576)
                self.assertFalse(eof)
                self.assertIn(b"200", await request(server.address, GET))
            finally:
                writer.close()
                await writer.wait_closed()

    async def test_peer_loss_during_deferred_read_retains_slot_until_cleanup(self):
        entered = asyncio.Event()
        cleanup = asyncio.Event()
        release = asyncio.Event()

        async def app(scope, receive, send):
            if scope["path"] == "/health":
                await send_reply(send)
                return
            try:
                await send({"type": "http.response.start", "status": 200})
                await send({"type": "http.response.body", "body": b"ready", "more_body": True})
                entered.set()
                await receive()
            finally:
                cleanup.set()
                while not release.is_set():
                    try:
                        await release.wait()
                    except asyncio.CancelledError:
                        continue

        async with Server(app, port=0, lifespan="off", max_tasks=1) as server:
            reader, writer = await asyncio.open_connection(*server.address)
            try:
                writer.write(b"POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 20\r\n\r\n")
                await writer.drain()
                self.assertIn(b"200", await read_head(reader))
                self.assertEqual(await read_chunk(reader), b"ready")
                await asyncio.wait_for(entered.wait(), 3)
                writer.close()
                await writer.wait_closed()
                await asyncio.wait_for(cleanup.wait(), 3)
                self.assertIn(b"503", await request(server.address, GET))
                release.set()
                await asyncio.wait_for(asyncio.gather(*tuple(server._tasks)), 3)
                self.assertIn(b"200", await request(server.address, GET))
            finally:
                release.set()
                writer.close()
                await writer.wait_closed()
