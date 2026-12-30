"""Real loopback listener ownership tests."""
import asyncio
import gc
import sys
import sysconfig
import unittest

from eggdrop import PreboundListener, RSGIServer, Server, ThreadedServer, WSGIServer
from test_wire import request

GET = b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"


async def asgi(scope, receive, send):
    await receive()
    await send({"type": "http.response.start", "status": 200,
                "headers": [(b"content-length", b"8")]})
    await send({"type": "http.response.body", "body": b"prebound"})


async def rsgi(scope, protocol):
    protocol.response_bytes(200, [], b"prebound")


def wsgi(environ, start):
    start("200 OK", [("Content-Length", "8")])
    return [b"prebound"]


def factories(listener):
    return (
        Server(asgi, lifespan="off", listener=listener),
        ThreadedServer(asgi, lifespan="off", listener=listener),
        RSGIServer(rsgi, listener=listener),
        WSGIServer(wsgi, listener=listener),
    )


class PreboundListenerTests(unittest.IsolatedAsyncioTestCase):
    async def test_all_adapters_adopt_exact_reserved_address(self):
        constructors = (
            lambda listener: Server(asgi, lifespan="off", listener=listener),
            lambda listener: ThreadedServer(asgi, lifespan="off", listener=listener),
            lambda listener: RSGIServer(rsgi, listener=listener),
            lambda listener: WSGIServer(wsgi, listener=listener),
        )
        for constructor in constructors:
            listener = PreboundListener()
            address = listener.address
            self.assertTrue(listener.available)
            with self.assertRaises(OSError):
                PreboundListener(*address)
            async with constructor(listener) as server:
                self.assertEqual(server.address, address)
                self.assertFalse(listener.available)
                listener.close()
                wire = await request(address, GET)
                self.assertIn(b"200", wire.split(b"\r\n", 1)[0])
                self.assertTrue(wire.endswith(b"prebound"), wire)
                self.assertEqual(server.admission.http_admitted, 1)
            with self.assertRaises(OSError):
                await asyncio.wait_for(asyncio.open_connection(*address), 3)
        if sysconfig.get_config_var("Py_GIL_DISABLED"):
            self.assertFalse(sys._is_gil_enabled())

    async def test_close_drop_and_idle_shutdown_release_unconnected_address(self):
        listener = PreboundListener()
        address = listener.address
        listener.close()
        listener.close()
        self.assertFalse(listener.available)
        next_listener = PreboundListener(*address)
        del next_listener
        gc.collect()
        held = PreboundListener(*address)
        async with Server(asgi, lifespan="off", listener=held):
            self.assertFalse(held.available)
        rebound = PreboundListener(*address)
        rebound.close()

    async def test_rejects_nonloopback_and_conflicting_arguments(self):
        for host in ("0.0.0.0", "::", "192.0.2.1", "localhost"):
            with self.assertRaises(ValueError):
                PreboundListener(host)
        listener = PreboundListener()
        for construct in (Server, ThreadedServer, RSGIServer, WSGIServer):
            with self.assertRaises(ValueError):
                construct(asgi, listener=listener, host="127.0.0.1")
            with self.assertRaises(ValueError):
                construct(asgi, listener=listener, port=0)
            with self.assertRaises(TypeError):
                construct(asgi, listener=object())
        self.assertTrue(listener.available)
        listener.close()

    async def test_start_failure_before_transfer_preserves_reservation(self):
        async def failing(scope, receive, send):
            await receive()
            await send({"type": "lifespan.startup.failed", "message": "intentional"})

        listener = PreboundListener()
        with self.assertRaises(RuntimeError):
            await Server(failing, lifespan="on", listener=listener).start()
        self.assertTrue(listener.available)
        async with Server(asgi, lifespan="off", listener=listener) as server:
            self.assertTrue((await request(server.address, GET)).endswith(b"prebound"))

    async def test_closed_and_transferred_handles_cannot_be_reused(self):
        listener = PreboundListener()
        listener.close()
        with self.assertRaises(RuntimeError):
            await Server(asgi, lifespan="off", listener=listener).start()
        held = PreboundListener()
        async with Server(asgi, lifespan="off", listener=held) as server:
            for other in factories(held):
                with self.assertRaises(RuntimeError):
                    await other.start()
            self.assertTrue((await request(server.address, GET)).endswith(b"prebound"))

    async def test_native_transfer_is_atomic_across_threads(self):
        from eggdrop import _native

        listener = PreboundListener()
        host, port = listener.address
        with self.assertRaises(ValueError):
            _native.start_native(lambda *_: None, host, port, 0, listener=listener)
        self.assertTrue(listener.available)

        def start():
            return _native.start_native(lambda *_: None, host, port, 1, listener=listener)

        results = await asyncio.gather(
            asyncio.to_thread(start), asyncio.to_thread(start), return_exceptions=True
        )
        handles = [result for result in results if not isinstance(result, BaseException)]
        try:
            self.assertEqual(len(handles), 1, results)
            self.assertEqual(handles[0].address, listener.address)
            self.assertEqual(sum(isinstance(result, RuntimeError) for result in results), 1)
            self.assertFalse(listener.available)
        finally:
            for handle in handles:
                handle.shutdown()
        rebound = PreboundListener(host, port)
        rebound.close()

    async def test_peer_abort_releases_admission_then_shutdown_closes_listener(self):
        entered, stopped = asyncio.Event(), asyncio.Event()

        async def blocked(scope, receive, send):
            if scope["path"] == "/":
                await asgi(scope, receive, send)
                return
            await receive()
            entered.set()
            try:
                self.assertEqual(await receive(), {"type": "http.disconnect"})
            finally:
                stopped.set()

        listener = PreboundListener()
        address = listener.address
        async with Server(blocked, lifespan="off", max_tasks=1, listener=listener) as server:
            reader, writer = await asyncio.open_connection(*address)
            writer.write(b"GET /blocked HTTP/1.1\r\nHost: localhost\r\n\r\n")
            await writer.drain()
            await asyncio.wait_for(entered.wait(), 3)
            self.assertEqual(server.admission.owned, 1)
            writer.transport.abort()
            await writer.wait_closed()
            await asyncio.wait_for(stopped.wait(), 5)
            async with asyncio.timeout(5):
                while server.admission.owned != 0:
                    await asyncio.sleep(0.01)
            self.assertTrue((await request(address, GET)).endswith(b"prebound"))
        with self.assertRaises(OSError):
            await asyncio.wait_for(asyncio.open_connection(*address), 3)
