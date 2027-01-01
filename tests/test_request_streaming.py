"""Native demand-driven request streaming over real HTTP/1.1 sockets."""
import asyncio
import queue
import sys
import sysconfig
import unittest

from eggdrop import Server, ThreadedServer
from test_wire import request

GET = b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"


async def send_reply(send, status=200, body=b"ok"):
    await send({"type": "http.response.start", "status": status})
    await send({"type": "http.response.body", "body": body})


async def read_head(reader):
    return await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 3)


class UploadTest(unittest.IsolatedAsyncioTestCase):
    async def test_request_terminal_signal_does_not_allocate_wait_tasks_per_chunk(self):
        payload = b"x" * (512 * 1024 + 7)
        completed = queue.Queue()

        async def app(scope, receive, send):
            if sysconfig.get_config_var("Py_GIL_DISABLED"):
                self.assertFalse(sys._is_gil_enabled())
            loop = asyncio.get_running_loop()
            previous_factory = loop.get_task_factory()
            wait_tasks = 0
            received = bytearray()
            events = 0

            def count_waits(loop, coroutine, **kwargs):
                nonlocal wait_tasks
                if getattr(coroutine, "__qualname__", "") == "Event.wait":
                    wait_tasks += 1
                if previous_factory is not None:
                    return previous_factory(loop, coroutine, **kwargs)
                return asyncio.Task(coroutine, loop=loop, **kwargs)

            loop.set_task_factory(count_waits)
            try:
                while True:
                    event = await receive()
                    self.assertEqual(event["type"], "http.request")
                    received.extend(event["body"])
                    events += 1
                    if not event["more_body"]:
                        break
            finally:
                loop.set_task_factory(previous_factory)

            # Cancel one post-EOF wait, then prove the next waiter still
            # observes response completion rather than a canceled signal.
            waiting = asyncio.create_task(receive())
            await asyncio.sleep(0)
            self.assertFalse(waiting.done())
            waiting.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await waiting
            next_waiter = asyncio.create_task(receive())
            try:
                await asyncio.sleep(0)
                self.assertFalse(next_waiter.done())
                await send_reply(send)
                self.assertEqual(
                    await asyncio.wait_for(next_waiter, 3),
                    {"type": "http.disconnect"},
                )
                self.assertEqual(await receive(), {"type": "http.disconnect"})
            finally:
                if not next_waiter.done():
                    next_waiter.cancel()
                    await asyncio.gather(next_waiter, return_exceptions=True)
            completed.put((bytes(received), events, wait_tasks))

        wire = (b"POST / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: " +
                str(len(payload)).encode() + b"\r\n\r\n" + payload)
        for server_type, options in ((Server, {}), (ThreadedServer, {"workers": 1})):
            with self.subTest(server=server_type.__name__):
                async with server_type(app, port=0, max_tasks=1, lifespan="off", **options) as server:
                    for _ in range(3):
                        self.assertIn(b"200", await request(server.address, wire))
                        received, events, wait_tasks = await asyncio.to_thread(completed.get, True, 5)
                        self.assertEqual(received, payload)
                        self.assertGreaterEqual(events, 10)
                        self.assertEqual(wait_tasks, 0, "upload reads must not spawn terminal wait tasks")
                        async with asyncio.timeout(5):
                            while server.admission.owned:
                                await asyncio.sleep(0.01)
                        self.assertEqual(server.admission.available, 1)

    async def test_first_chunk_before_upload_finishes(self):
        first = asyncio.Event()
        all_data = bytearray()
        lengths = []
        terminal = []
        payload = b"x" * (192 * 1024 + 17)
        async def app(scope, receive, send):
            while True:
                event = await receive()
                self.assertEqual(event["type"], "http.request")
                all_data.extend(event["body"])
                lengths.append(len(event["body"]))
                if not event["more_body"]:
                    terminal.append(event["body"])
                    break
                first.set()
            await send_reply(send)

        async with Server(app, lifespan="off", port=0) as server:
            reader, writer = await asyncio.open_connection(*server.address)
            try:
                writer.write(b"POST / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: " +
                             str(len(payload)).encode() + b"\r\n\r\n" + payload[:17])
                await writer.drain()
                await asyncio.wait_for(first.wait(), 3)
                self.assertEqual(all_data, payload[:17])
                writer.write(payload[17:])
                await writer.drain()
                reply = await asyncio.wait_for(reader.read(), 5)
                self.assertIn(b"200", reply)
                self.assertEqual(all_data, payload)
                self.assertEqual(terminal, [b""])
                self.assertLessEqual(max(lengths), 65536)
            finally:
                writer.close()
                await writer.wait_closed()

    async def test_expect_no_read_rejects_without_continue(self):
        called = asyncio.Event()
        async def app(scope, receive, send):
            called.set()
            await send_reply(send, 403)
        async with Server(app, lifespan="off", port=0) as server:
            reader, writer = await asyncio.open_connection(*server.address)
            try:
                writer.write(b"POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 20\r\nExpect: 100-continue\r\n\r\n")
                await writer.drain()
                head = await read_head(reader)
                self.assertTrue(called.is_set())
                self.assertIn(b"403", head)
                self.assertNotIn(b"100 Continue", head)
                self.assertIn(b"connection: close", head.lower())
                self.assertEqual(await asyncio.wait_for(reader.read(), 3), b"ok")
            finally:
                writer.close()
                await writer.wait_closed()

    async def test_expect_demand_read_sends_continue_then_payload(self):
        started, demand = asyncio.Event(), asyncio.Event()
        received = bytearray()
        async def app(scope, receive, send):
            started.set()
            await demand.wait()
            while True:
                event = await receive()
                self.assertEqual(event["type"], "http.request")
                received.extend(event["body"])
                if not event["more_body"]:
                    break
            await send_reply(send)
        async with Server(app, lifespan="off", port=0) as server:
            reader, writer = await asyncio.open_connection(*server.address)
            try:
                writer.write(b"POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 3\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n")
                await writer.drain()
                await asyncio.wait_for(started.wait(), 3)
                with self.assertRaises(asyncio.TimeoutError):
                    await asyncio.wait_for(reader.read(1), 0.15)
                demand.set()
                self.assertIn(b"100 Continue", await read_head(reader))
                writer.write(b"abc")
                await writer.drain()
                self.assertIn(b"200", await asyncio.wait_for(reader.read(), 3))
                self.assertEqual(received, b"abc")
            finally:
                demand.set()
                writer.close()
                await writer.wait_closed()

    async def test_chunked_complete_keepalive_and_terminal(self):
        seen = []
        async def app(scope, receive, send):
            data = bytearray()
            while True:
                event = await receive()
                self.assertEqual(event["type"], "http.request")
                data.extend(event["body"])
                if not event["more_body"]:
                    break
            seen.append(bytes(data))
            await send_reply(send)
        async with Server(app, lifespan="off", port=0) as server:
            reader, writer = await asyncio.open_connection(*server.address)
            try:
                writer.write(b"POST / HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n2\r\nde\r\n0\r\n\r\n")
                await writer.drain()
                self.assertIn(b"200", await read_head(reader))
                self.assertEqual(await reader.readexactly(2), b"ok")
                writer.write(GET)
                await writer.drain()
                self.assertIn(b"200", await asyncio.wait_for(reader.read(), 3))
                self.assertEqual(seen, [b"abcde", b""])
            finally:
                writer.close()
                await writer.wait_closed()

    async def test_chunked_limit_no_successful_eof(self):
        seen = 0
        completed = False
        async def app(scope, receive, send):
            nonlocal seen, completed
            while True:
                event = await receive()
                if event["type"] == "http.disconnect":
                    return
                seen += len(event["body"])
                if not event["more_body"]:
                    completed = True
                    break
            await send_reply(send)
        async with Server(app, lifespan="off", port=0) as server:
            reader, writer = await asyncio.open_connection(*server.address)
            try:
                writer.write(b"POST / HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n")
                for _ in range(17):
                    writer.write(b"10000\r\n" + b"x" * 65536 + b"\r\n")
                writer.write(b"0\r\n\r\n")
                await writer.drain()
                head = await read_head(reader)
                self.assertIn(b"413", head)
                self.assertLessEqual(seen, 1048576)
                self.assertFalse(completed)
            finally:
                writer.close()
                await writer.wait_closed()

    async def test_cancelled_receive_preserves_pending_chunk(self):
        pending, cancelled = asyncio.Event(), asyncio.Event()
        contents = bytearray()
        async def app(scope, receive, send):
            async def run():
                pending.set()
                return await receive()
            task = asyncio.create_task(run())
            await pending.wait()
            # Yield once so the native request has been registered.
            await asyncio.sleep(0)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            cancelled.set()
            while True:
                event = await receive()
                self.assertEqual(event["type"], "http.request")
                contents.extend(event["body"])
                if not event["more_body"]:
                    break
            await send_reply(send)
        async with Server(app, lifespan="off", port=0) as server:
            reader, writer = await asyncio.open_connection(*server.address)
            try:
                writer.write(b"POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 6\r\nConnection: close\r\n\r\n")
                await writer.drain()
                await asyncio.wait_for(cancelled.wait(), 3)
                writer.write(b"abcdef")
                await writer.drain()
                self.assertIn(b"200", await asyncio.wait_for(reader.read(), 3))
                self.assertEqual(contents, b"abcdef")
            finally:
                writer.close()
                await writer.wait_closed()

    async def test_incomplete_upload_cancels_and_recovers(self):
        first, stopped = asyncio.Event(), asyncio.Event()
        completed = False
        async def app(scope, receive, send):
            nonlocal completed
            if scope["path"] == "/health":
                await send_reply(send)
                return
            try:
                event = await receive()
                self.assertEqual(event["body"], b"abc")
                self.assertTrue(event["more_body"])
                first.set()
                while True:
                    event = await receive()
                    if event["type"] == "http.disconnect":
                        return
                    if not event["more_body"]:
                        completed = True
                        break
                await send_reply(send)
            finally:
                stopped.set()
        async with Server(app, lifespan="off", port=0, max_tasks=1) as server:
            reader, writer = await asyncio.open_connection(*server.address)
            writer.write(b"POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 20\r\n\r\nabc")
            await writer.drain()
            await asyncio.wait_for(first.wait(), 3)
            writer.close()
            await writer.wait_closed()
            await asyncio.wait_for(stopped.wait(), 3)
            await asyncio.wait_for(asyncio.gather(*tuple(server._tasks)), 3)
            self.assertFalse(completed)
            self.assertIn(b"200", await request(server.address, GET))

    async def test_early_response_interrupts_pending_read(self):
        checked = asyncio.Event()
        async def app(scope, receive, send):
            reading = asyncio.Event()
            async def read():
                reading.set()
                return await receive()
            job = asyncio.create_task(read())
            await reading.wait()
            await asyncio.sleep(0)
            await send_reply(send, 403)
            self.assertEqual(await asyncio.wait_for(job, 1), {"type": "http.disconnect"})
            checked.set()
        async with Server(app, lifespan="off", port=0) as server:
            reader, writer = await asyncio.open_connection(*server.address)
            try:
                writer.write(b"POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 20\r\n\r\n")
                await writer.drain()
                head = await read_head(reader)
                self.assertIn(b"403", head)
                self.assertIn(b"connection: close", head.lower())
                self.assertEqual(await asyncio.wait_for(reader.read(), 3), b"ok")
                await asyncio.wait_for(checked.wait(), 3)
                await asyncio.wait_for(asyncio.gather(*tuple(server._tasks)), 3)
            finally:
                writer.close()
                await writer.wait_closed()
