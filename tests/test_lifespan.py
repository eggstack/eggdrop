"""ASGI lifespan 2.0 via installed wheels and actual H1 requests."""
import asyncio
from contextlib import asynccontextmanager
import importlib.util
import socket
import unittest

from eggdrop import Server
from test_wire import request

GET = b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"


async def reply(send, body=b"ok"):
    await send({"type": "http.response.start", "status": 200})
    await send({"type": "http.response.body", "body": body})


def vacant_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class LifespanTest(unittest.IsolatedAsyncioTestCase):
    async def test_readiness_state_and_exact_shutdown_once(self):
        events = []
        startup, ready = asyncio.Event(), asyncio.Event()
        shutting, release = asyncio.Event(), asyncio.Event()
        shared = []
        loop = asyncio.get_running_loop()

        async def app(scope, receive, send):
            self.assertIs(asyncio.get_running_loop(), loop)
            if scope["type"] == "lifespan":
                self.assertEqual(scope["asgi"]["spec_version"], "2.0")
                events.append((await receive())["type"])
                scope["state"].update(counter=0, shared=shared)
                startup.set()
                await ready.wait()
                await send({"type": "lifespan.startup.complete"})
                events.append((await receive())["type"])
                shutting.set()
                await release.wait()
                await send({"type": "lifespan.shutdown.complete"})
                return
            self.assertIs(scope["state"]["shared"], shared)
            self.assertEqual(scope["state"]["counter"], 0)
            scope["state"]["counter"] += 1
            shared.append(1)
            await reply(send, str(len(shared)).encode())

        port = vacant_port()
        server = Server(app, port=port)
        starter = asyncio.create_task(server.start())
        await asyncio.wait_for(startup.wait(), 2)
        try:
            with self.assertRaises(RuntimeError):
                _ = server.address
            with self.assertRaises(OSError):
                await asyncio.open_connection("127.0.0.1", port)
            with self.assertRaisesRegex(RuntimeError, "startup in progress"):
                await server.shutdown()
            ready.set()
            await asyncio.wait_for(starter, 3)
            self.assertTrue((await request(server.address, GET)).endswith(b"1"))
            self.assertTrue((await request(server.address, GET)).endswith(b"2"))
            first = asyncio.create_task(server.shutdown())
            await asyncio.wait_for(shutting.wait(), 3)
            with self.assertRaises(OSError):
                await asyncio.open_connection("127.0.0.1", port)
            self.assertFalse(first.done())
            second = asyncio.create_task(server.shutdown())
            first.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await first
            self.assertFalse(second.done())
            release.set()
            await asyncio.wait_for(second, 3)
            await server.shutdown()
            self.assertEqual(events, ["lifespan.startup", "lifespan.shutdown"])
        finally:
            ready.set()
            release.set()
            if not starter.done():
                starter.cancel()
                await asyncio.gather(starter, return_exceptions=True)
            await server.shutdown()

    async def test_auto_unsupported_and_off(self):
        seen = []
        async def app(scope, receive, send):
            seen.append(scope["type"])
            if scope["type"] == "lifespan":
                scope["state"]["not_ready"] = True
                raise NotImplementedError
            self.assertNotIn("state", scope)
            await reply(send)
        async with Server(app, port=0) as server:
            self.assertIn(b"200", await request(server.address, GET))
        self.assertEqual(seen, ["lifespan", "http"])
        seen.clear()
        async with Server(app, port=0, lifespan="off") as server:
            self.assertIn(b"200", await request(server.address, GET))
        self.assertEqual(seen, ["http"])
        with self.assertRaisesRegex(RuntimeError, "did not complete startup"):
            await Server(app, port=0, lifespan="on").start()

    async def test_explicit_startup_failure_even_in_auto(self):
        for mode in ("auto", "on"):
            with self.subTest(mode=mode):
                port = vacant_port()
                stopped = asyncio.Event()
                async def app(scope, receive, send):
                    try:
                        self.assertEqual((await receive())["type"], "lifespan.startup")
                        await send({"type": "lifespan.startup.failed", "message": "fixture"})
                        await asyncio.Event().wait()
                    finally:
                        stopped.set()
                s = Server(app, port=port, lifespan=mode, lifespan_timeout=1)
                with self.assertRaisesRegex(RuntimeError, "startup failed: fixture"):
                    await s.start()
                await asyncio.wait_for(stopped.wait(), 1)
                with self.assertRaises(OSError):
                    await asyncio.open_connection("127.0.0.1", port)
                await s.shutdown()

    async def test_startup_timeout_and_cancellation(self):
        for cancel in (False, True):
            with self.subTest(cancel=cancel):
                entered, stopped = asyncio.Event(), asyncio.Event()
                async def app(scope, receive, send):
                    await receive()
                    entered.set()
                    try:
                        await asyncio.Event().wait()
                    finally:
                        stopped.set()
                s = Server(app, port=0, lifespan="on", lifespan_timeout=0.1)
                task = asyncio.create_task(s.start())
                await asyncio.wait_for(entered.wait(), 1)
                if cancel:
                    task.cancel()
                with self.assertRaises(asyncio.CancelledError if cancel else TimeoutError):
                    await task
                await asyncio.wait_for(stopped.wait(), 1)
                with self.assertRaises(RuntimeError):
                    _ = s.address
                await s.shutdown()

    async def test_bind_failure_after_startup_runs_shutdown(self):
        seen = []
        async def app(scope, receive, send):
            seen.append((await receive())["type"])
            await send({"type": "lifespan.startup.complete"})
            seen.append((await receive())["type"])
            await send({"type": "lifespan.shutdown.complete"})
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            sock.listen()
            s = Server(app, port=sock.getsockname()[1], lifespan="on", lifespan_timeout=1)
            with self.assertRaises(RuntimeError):
                await s.start()
        self.assertEqual(seen, ["lifespan.startup", "lifespan.shutdown"])
        await s.shutdown()

    async def test_shutdown_failure_and_timeout_are_not_success(self):
        for kind in ("failed", "timeout", "noack", "complete_hangs"):
            with self.subTest(kind=kind):
                stopped = asyncio.Event()
                async def app(scope, receive, send):
                    if scope["type"] == "http":
                        await reply(send)
                        return
                    try:
                        await receive()
                        await send({"type": "lifespan.startup.complete"})
                        await receive()
                        if kind == "failed":
                            await send({"type": "lifespan.shutdown.failed", "message": "fixture"})
                        elif kind == "timeout":
                            await asyncio.Event().wait()
                        elif kind == "complete_hangs":
                            await send({"type": "lifespan.shutdown.complete"})
                            await asyncio.Event().wait()
                    finally:
                        stopped.set()
                s = await Server(app, port=0, lifespan="on", lifespan_timeout=0.15).start()
                address = s.address
                self.assertIn(b"200", await request(address, GET))
                with self.assertRaises(TimeoutError if kind in ("timeout", "complete_hangs") else RuntimeError):
                    await s.shutdown()
                await asyncio.wait_for(stopped.wait(), 1)
                with self.assertRaises(OSError):
                    await asyncio.open_connection(*address)

    async def test_unexpected_lifespan_exit_closes_service(self):
        die = asyncio.Event()
        async def app(scope, receive, send):
            if scope["type"] == "http":
                await reply(send)
                return
            await receive()
            await send({"type": "lifespan.startup.complete"})
            await die.wait()
            raise RuntimeError("fixture")
        s = await Server(app, port=0, lifespan="on").start()
        address = s.address
        self.assertIn(b"200", await request(address, GET))
        die.set()
        # Wait explicitly for the lifespan task and its done callback.
        await asyncio.wait({s._lifespan.task})
        await asyncio.sleep(0)
        with self.assertRaisesRegex(RuntimeError, "exited before shutdown"):
            await s.shutdown()
        with self.assertRaises(OSError):
            await asyncio.open_connection(*address)

    async def test_shutdown_waits_for_owned_http_cleanup(self):
        release, cleaning, finished = asyncio.Event(), asyncio.Event(), asyncio.Event()
        stopped = asyncio.Event()
        async def app(scope, receive, send):
            if scope["type"] == "lifespan":
                await receive()
                scope["state"]["resource"] = []
                await send({"type": "lifespan.startup.complete"})
                await receive()
                self.assertTrue(finished.is_set())
                stopped.set()
                await send({"type": "lifespan.shutdown.complete"})
                return
            await reply(send)
            cleaning.set()
            while not release.is_set():
                try:
                    await release.wait()
                except asyncio.CancelledError:
                    continue
            scope["state"]["resource"].append("done")
            finished.set()
        s = await Server(app, port=0, lifespan="on", lifespan_timeout=1).start()
        try:
            self.assertIn(b"200", await request(s.address, GET))
            await asyncio.wait_for(cleaning.wait(), 1)
            with self.assertRaisesRegex(RuntimeError, "did not drain"):
                await s.shutdown()
            self.assertFalse(stopped.is_set())
            release.set()
            await asyncio.wait_for(finished.wait(), 1)
            await asyncio.wait_for(s.shutdown(), 3)
            self.assertTrue(stopped.is_set())
        finally:
            release.set()
            await s.shutdown()

    @unittest.skipUnless(importlib.util.find_spec("fastapi"), "install requirements-framework.txt")
    async def test_fastapi_lifespan_state_on_serving_loop(self):
        from fastapi import FastAPI, Request
        loop = asyncio.get_running_loop()
        events = []
        @asynccontextmanager
        async def life(app):
            self.assertIs(asyncio.get_running_loop(), loop)
            events.append("start")
            yield {"shared": []}
            events.append("stop")

        app = FastAPI(lifespan=life)
        @app.get("/")
        async def route(request: Request):
            self.assertIs(asyncio.get_running_loop(), loop)
            request.state.shared.append(1)
            return {"count": len(request.state.shared)}

        async with Server(app, port=0) as s:
            self.assertEqual(events, ["start"])
            self.assertTrue((await request(s.address, GET)).endswith(b'{"count":1}'))
            self.assertTrue((await request(s.address, GET)).endswith(b'{"count":2}'))
        self.assertEqual(events, ["start", "stop"])

    async def test_invalid_mode_and_timeouts(self):
        for kwargs in ({"lifespan": "bad"}, {"lifespan_timeout": 0},
                       {"lifespan_timeout": float("inf")}, {"lifespan_timeout": True}):
            with self.assertRaises(ValueError):
                Server(lambda *_: None, **kwargs)

    async def test_startup_complete_then_exit_is_not_unsupported(self):
        async def app(scope, receive, send):
            await receive()
            await send({"type": "lifespan.startup.complete"})
        s = Server(app, port=0)
        with self.assertRaisesRegex(RuntimeError, "exited after startup"):
            await s.start()
        with self.assertRaises(RuntimeError):
            _ = s.address

    @unittest.skipUnless(importlib.util.find_spec("starlette"), "install requirements-framework.txt")
    async def test_starlette_lifespan_state(self):
        from starlette.applications import Starlette
        from starlette.responses import PlainTextResponse
        from starlette.routing import Route
        shared = []
        @asynccontextmanager
        async def life(app):
            yield {"items": shared}
            self.assertEqual(shared, [1, 1])
        async def endpoint(request):
            request.state.items.append(1)
            return PlainTextResponse(str(len(request.state.items)))
        app = Starlette(routes=[Route("/", endpoint)], lifespan=life)
        async with Server(app, port=0) as s:
            self.assertTrue((await request(s.address, GET)).endswith(b"1"))
            self.assertTrue((await request(s.address, GET)).endswith(b"2"))
