"""ASGI HTTP/1.1 terminal trailer qualification."""
import asyncio
import unittest

from eggdrop import Limits, Server, ThreadedServer
from test_streaming import read_chunk
from test_wire import request

GET = b"GET / HTTP/1.1\r\nHost: localhost\r\nTE: trailers\r\nConnection: close\r\n\r\n"


class TrailerTests(unittest.IsolatedAsyncioTestCase):
    async def test_body_then_multiple_trailer_messages(self):
        release = asyncio.Event()
        async def app(scope, receive, send):
            self.assertEqual(scope["extensions"]["http.response.trailers"], {})
            await send({"type": "http.response.start", "status": 200, "trailers": True,
                        "headers": [(b"trailer", b"x-end, x-count"), (b"content-length", b"5")]})
            await send({"type": "http.response.body", "body": b"first"})
            await release.wait()
            await send({"type": "http.response.trailers", "headers": [(b"x-end", b"a")],
                        "more_trailers": True})
            await send({"type": "http.response.trailers", "headers": [(b"x-end", b"b"), (b"x-count", b"2")]})
        async with Server(app, lifespan="off", port=0) as server:
            r, w = await asyncio.open_connection(*server.address)
            try:
                w.write(GET)
                await w.drain()
                head = (await asyncio.wait_for(r.readuntil(b"\r\n\r\n"), 3)).lower()
                self.assertIn(b"200", head)
                self.assertIn(b"transfer-encoding: chunked", head)
                self.assertNotIn(b"content-length:", head)
                self.assertIn(b"trailer: x-end, x-count", head)
                self.assertEqual(await read_chunk(r), b"first")
                with self.assertRaises(asyncio.TimeoutError):
                    await asyncio.wait_for(r.read(1), 0.05)
                release.set()
                terminal = await asyncio.wait_for(r.read(), 3)
                self.assertTrue(terminal.startswith(b"0\r\n"), terminal)
                self.assertIn(b"x-end: a\r\n", terminal.lower())
                self.assertIn(b"x-end: b\r\n", terminal.lower())
                self.assertIn(b"x-count: 2\r\n", terminal.lower())
                self.assertTrue(terminal.endswith(b"\r\n\r\n"))
            finally:
                release.set()
                w.close()
                await w.wait_closed()

    async def test_scope_negotiation_empty_trailers_and_other_owners(self):
        for owner in (Server, ThreadedServer):
            async def app(scope, receive, send):
                supported = "http.response.trailers" in scope["extensions"]
                if supported:
                    await send({"type": "http.response.start", "status": 200, "trailers": True,
                                "headers": [(b"trailer", b"x-unused")]})
                    await send({"type": "http.response.body", "body": b""})
                    await send({"type": "http.response.trailers", "headers": []})
                else:
                    await send({"type": "http.response.start", "status": 200,
                                "headers": [(b"x-unsupported", b"yes")]})
                    await send({"type": "http.response.body", "body": b"normal"})
            async with owner(app, lifespan="off", port=0) as server:
                wire = await request(server.address, GET.replace(b"TE: trailers", b"TE: gzip, Trailers"))
                self.assertIn(b"trailer: x-unused", wire.lower())
                self.assertTrue(wire.endswith(b"0\r\n\r\n"), wire)
                for query in (GET.replace(b"TE: trailers\r\n", b""),
                              GET.replace(b"HTTP/1.1", b"HTTP/1.0"),
                              GET.replace(b"GET", b"HEAD"),
                              GET.replace(b"TE: trailers", b"TE: gzip\r\nTE: trailers")):
                    wire = await request(server.address, query)
                    self.assertIn(b"x-unsupported: yes", wire.lower())
                    self.assertNotIn(b"trailer:", wire.lower())

    async def test_incomplete_or_invalid_trailers_truncate_without_success(self):
        for headers in (None, [(b"x-undeclared", b"no")], [(b"x-end", b"x" * 8192)]):
            release = asyncio.Event()
            seen = []
            async def app(scope, receive, send):
                seen.append(scope["path"])
                await send({"type": "http.response.start", "status": 200, "trailers": True,
                            "headers": [(b"trailer", b"x-end")]})
                await send({"type": "http.response.body", "body": b"first"})
                await release.wait()
                if headers is not None:
                    await send({"type": "http.response.trailers", "headers": headers})
            async with Server(app, lifespan="off", port=0) as server:
                r, w = await asyncio.open_connection(*server.address)
                try:
                    w.write(GET.replace(b"Connection: close", b"Connection: keep-alive")
                            + GET.replace(b"GET /", b"GET /next"))
                    await w.drain()
                    self.assertIn(b"200", await asyncio.wait_for(r.readuntil(b"\r\n\r\n"), 3))
                    self.assertEqual(await read_chunk(r), b"first")
                    release.set()
                    self.assertEqual(await asyncio.wait_for(r.read(), 3), b"")
                finally:
                    release.set()
                    w.close()
                    await w.wait_closed()
            self.assertEqual(seen, ["/"])

    async def test_invalid_declaration_and_pathsend_refused_before_commit(self):
        for declaration, pathsend in ((b"content-length", False), (b"x-end", True)):
            async def app(scope, receive, send):
                await send({"type": "http.response.start", "status": 200, "trailers": True,
                            "headers": [(b"trailer", declaration)]})
                if pathsend:
                    await send({"type": "http.response.pathsend", "path": "/never-opened"})
                else:
                    await send({"type": "http.response.body", "body": b"NEVER-SENT"})
            async with Server(app, lifespan="off", port=0) as server:
                wire = await request(server.address, GET)
                self.assertIn(b"500", wire)
                self.assertNotIn(b"NEVER-SENT", wire)
                self.assertNotIn(b"trailer:", wire.lower())

    async def test_runnable_example(self):
        from examples.trailers_app import create_server
        async with create_server(port=0) as server:
            wire = await request(server.address, GET)
            self.assertIn(b"x-record-count: 1", wire.lower())
            wire = await request(server.address, GET.replace(b"TE: trailers\r\n", b""))
            self.assertIn(b"one\n", wire)
            self.assertNotIn(b"trailer:", wire.lower())

    async def test_trailer_timeout_cancels_pending_application(self):
        cancelled = asyncio.Event()
        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 200, "trailers": True,
                        "headers": [(b"trailer", b"x-end")]})
            await send({"type": "http.response.body", "body": b"first"})
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()
        async with Server(app, lifespan="off", port=0, limits=Limits(response_write_timeout=0.2)) as server:
            r, w = await asyncio.open_connection(*server.address)
            try:
                w.write(GET)
                await w.drain()
                self.assertIn(b"200", await asyncio.wait_for(r.readuntil(b"\r\n\r\n"), 3))
                self.assertEqual(await read_chunk(r), b"first")
                self.assertEqual(await asyncio.wait_for(r.read(), 3), b"")
                await asyncio.wait_for(cancelled.wait(), 3)
            finally:
                w.close()
                await w.wait_closed()
