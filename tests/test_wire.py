import asyncio
import unittest
import sys
import sysconfig
from eggdrop import Limits, Server
from unittest.mock import patch


async def request(address, wire):
    reader, writer = await asyncio.open_connection(*address)
    try:
        writer.write(wire)
        await writer.drain()
        response = await asyncio.wait_for(reader.read(), 15)
        return response
    finally:
        writer.close()
        await writer.wait_closed()


class WireTest(unittest.IsolatedAsyncioTestCase):
    async def test_scope_and_duplicate_headers(self):
        seen = []
        async def app(scope, receive, send):
            events = [await receive()]
            while events[-1]["more_body"]:
                events.append(await receive())
            seen.append((scope, events))
            await send({"type": "http.response.start", "status": 200,
                        "headers": [(b"set-cookie", b"a=1"), (b"set-cookie", b"b=2"),
                                    (b"x-byte", b"\xff")]})
            await send({"type": "http.response.body", "body": b"hello"})
        async with Server(app, lifespan="off", port=0) as s:
            wire = await request(s.address, b"POST /a%20b?x=1 HTTP/1.1\r\nHost: localhost\r\nX-Test: 1\r\nX-Test: 2\r\nContent-Length: 3\r\nConnection: close\r\n\r\nabc")
        self.assertIn(b"200", wire)
        self.assertIn(b"set-cookie: a=1", wire.lower())
        self.assertIn(b"set-cookie: b=2", wire.lower())
        self.assertIn(b"x-byte: \xff", wire.lower())
        self.assertTrue(wire.endswith(b"hello"))
        scope, events = seen[0]
        self.assertEqual(scope["path"], "/a b")
        self.assertEqual(scope["raw_path"], b"/a%20b")
        self.assertEqual(scope["query_string"], b"x=1")
        self.assertEqual(scope["root_path"], "")
        self.assertEqual(scope["http_version"], "1.1")
        self.assertEqual([v for n, v in scope["headers"] if n == b"x-test"], [b"1", b"2"])
        self.assertEqual(b"".join(e["body"] for e in events), b"abc")
        self.assertEqual(events[-1], {"type": "http.request", "body": b"", "more_body": False})

    async def test_head_representation_length_without_payload_allocation(self):
        class Body(bytes):
            def __len__(self):
                return 1

        async def app(scope, receive, send):
            headers = []
            body = b""
            status = 200
            path = scope["path"]
            if path == "/declared":
                headers = [(b"content-length", b"1099511627776")]
            elif path == "/duplicate":
                headers = [(b"content-length", b"1"), (b"content-length", b"2")]
            elif path == "/subclass":
                body = Body(b"actual")
            elif path in ("/two", "/over-cap", "/204", "/205", "/304"):
                body = b"cdefg" if path == "/over-cap" else b"cd"
                if path in ("/204", "/205", "/304"):
                    status = int(path[1:])
            else:
                body = b"actual"
            await send({"type": "http.response.start", "status": status, "headers": headers})
            if path in ("/two", "/over-cap", "/204", "/205", "/304"):
                await send({"type": "http.response.body", "body": b"ab", "more_body": True})
            await send({"type": "http.response.body", "body": body})

        async with Server(app, lifespan="off", port=0, limits=Limits(max_buffered_response_bytes=6)) as server:
            for path, expected in ((b"/declared", b"1099511627776"), (b"/actual", b"6"),
                                   (b"/two", b"4"), (b"/subclass", b"6")):
                wire = await request(server.address, b"HEAD " + path +
                    b" HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                head, body = wire.split(b"\r\n\r\n", 1)
                self.assertIn(b"200", head)
                self.assertIn(b"content-length: " + expected, head.lower())
                self.assertEqual(body, b"")
            for path in (b"/duplicate", b"/over-cap"):
                wire = await request(server.address, b"HEAD " + path +
                    b" HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                self.assertIn(b"500", wire)
                self.assertTrue(wire.endswith(b"\r\n\r\n"))
            for path in (b"/actual", b"/subclass"):
                wire = await request(server.address, b"GET " + path +
                    b" HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                self.assertTrue(wire.endswith(b"actual"))
            for method in (b"GET", b"HEAD"):
                for code in (b"204", b"205", b"304"):
                    head, body = (await request(server.address, method + b" /" + code +
                        b" HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")).split(b"\r\n\r\n", 1)
                    self.assertEqual(code, head.split(b" ", 2)[1])
                    self.assertEqual(body, b"")

    async def test_empty_body_and_sanitized_error(self):
        async def app(scope, receive, send):
            self.assertEqual(await receive(), {"type": "http.request", "body": b"", "more_body": False})
            raise ValueError("SECRET-DO-NOT-REFLECT")
        async with Server(app, lifespan="off", port=0) as s:
            wire = await request(s.address, b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        self.assertIn(b"500", wire)
        self.assertNotIn(b"SECRET-DO-NOT-REFLECT", wire)

    async def test_out_of_order(self):
        async def app(scope, receive, send):
            await send({"type": "http.response.body", "body": b"bad"})
        async with Server(app, lifespan="off", port=0) as s:
            wire = await request(s.address, b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        self.assertIn(b"500", wire)
        self.assertNotIn(b"bad", wire)

    async def test_admission_and_recovery(self):
        two_started = asyncio.Event()
        release = asyncio.Event()
        active = 0
        peak = 0
        async def app(scope, receive, send):
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            try:
                if active == 2:
                    two_started.set()
                if scope["path"] == "/hold":
                    await release.wait()
                await send({"type": "http.response.start", "status": 200})
                await send({"type": "http.response.body", "body": b"ok"})
            finally:
                active -= 1

        async with Server(app, lifespan="off", port=0, max_tasks=2) as s:
            hold = b"GET /hold HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
            jobs = [asyncio.create_task(request(s.address, hold)) for _ in range(2)]
            try:
                await asyncio.wait_for(two_started.wait(), 3)
                refused = await request(s.address, hold)
                self.assertIn(b"503", refused)
            finally:
                release.set()
                replies = await asyncio.gather(*jobs)
            self.assertTrue(all(b"200" in wire for wire in replies))
            next_reply = await request(s.address, b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            self.assertIn(b"200", next_reply)
        self.assertEqual(peak, 2)
        self.assertEqual(active, 0)

    async def test_disconnect_releases_app_task(self):
        started = asyncio.Event()
        stopped = asyncio.Event()
        async def app(scope, receive, send):
            if scope["path"] == "/hold":
                try:
                    started.set()
                    await asyncio.Event().wait()
                finally:
                    stopped.set()
            else:
                await send({"type": "http.response.start", "status": 200})
                await send({"type": "http.response.body", "body": b"ok"})
        async with Server(app, lifespan="off", port=0, max_tasks=1) as s:
            reader, writer = await asyncio.open_connection(*s.address)
            writer.write(b"GET /hold HTTP/1.1\r\nHost: localhost\r\n\r\n")
            await writer.drain()
            await asyncio.wait_for(started.wait(), 3)
            writer.close()
            await writer.wait_closed()
            await asyncio.wait_for(stopped.wait(), 5)
            reply = await request(s.address, b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            self.assertIn(b"200", reply)

    async def test_native_disconnect_wakeup_and_cleanup_admission(self):
        started = asyncio.Event()
        cleaning = asyncio.Event()
        release = asyncio.Event()
        finished = asyncio.Event()
        disconnect_events = []

        async def app(scope, receive, send):
            if scope["path"] == "/hold":
                await receive()
                started.set()
                try:
                    disconnect_events.append(await receive())  # native disconnect
                finally:
                    cleaning.set()
                    # An application is allowed to do asynchronous cleanup.
                    # Even if cancelled again, it remains admitted until done.
                    while not release.is_set():
                        try:
                            await release.wait()
                        except asyncio.CancelledError:
                            continue
                    finished.set()
            else:
                await send({"type": "http.response.start", "status": 200})
                await send({"type": "http.response.body", "body": b"ok"})

        # Fail if the app bridge uses asyncio.sleep polling again.
        with patch("eggdrop.asyncio.sleep", side_effect=AssertionError("polling not allowed")):
            async with Server(app, lifespan="off", port=0, max_tasks=1) as s:
                reader, writer = await asyncio.open_connection(*s.address)
                writer.write(b"GET /hold HTTP/1.1\r\nHost: localhost\r\n\r\n")
                await writer.drain()
                await asyncio.wait_for(started.wait(), 3)
                writer.close()
                await writer.wait_closed()
                try:
                    await asyncio.wait_for(cleaning.wait(), 5)
                    self.assertEqual(disconnect_events, [{"type": "http.disconnect"}])
                    held = s.admission
                    self.assertEqual((held.owned, held.http_admitted, held.http_rejected),
                                     (1, 1, 0))
                    refused = await request(s.address, b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                    self.assertIn(b"503", refused)
                    self.assertEqual(s.admission.http_rejected, 1)
                finally:
                    release.set()
                await asyncio.wait_for(finished.wait(), 3)
                # Wait for the owner task (including its finalizer) to finish.
                await asyncio.wait_for(asyncio.gather(*tuple(s._tasks)), 3)
                self.assertEqual((s.admission.available, s.admission.owned), (1, 0))
                reply = await request(s.address, b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                self.assertIn(b"200", reply)

    async def test_late_registration_after_handler_timeout(self):
        pending = asyncio.Queue()

        class DeferredServer(Server):
            def _submit(self, raw_scope, responder):
                self._loop.call_soon_threadsafe(pending.put_nowait, responder)

        async def app(scope, receive, send):
            self.fail("application must not run")

        async with DeferredServer(app, lifespan="off", port=0, max_tasks=1) as s:
            job = asyncio.create_task(request(s.address, b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"))
            responder = await asyncio.wait_for(pending.get(), 3)
            # The actual transport handler times out while no callback is
            # registered; late registration must report cancellation.
            await asyncio.wait_for(job, 15)
            self.assertTrue(responder.closed)
            fired = []
            self.assertFalse(responder.register_disconnect(lambda: fired.append(1)))
            with self.assertRaises(RuntimeError):
                responder.register_disconnect(lambda: fired.append(2))
            self.assertFalse(fired)

    async def test_gil_remains_disabled_if_free_threaded(self):
        if sysconfig.get_config_var("Py_GIL_DISABLED"):
            self.assertFalse(sys._is_gil_enabled())

    async def test_body_limit(self):
        called = False
        async def app(scope, receive, send):
            nonlocal called
            called = True
        async with Server(app, lifespan="off", port=0) as s:
            wire = await request(s.address, b"POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 1048577\r\nConnection: close\r\n\r\n")
        self.assertIn(b"413", wire)
        self.assertFalse(called)

if __name__ == "__main__":
    unittest.main()
