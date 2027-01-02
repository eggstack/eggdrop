"""Opt-in drain qualification over installed native loopback connections."""
import asyncio
import struct
import sys
import sysconfig
import threading
import unittest

from eggdrop import RSGIServer, Server, ThreadedServer, WSGIServer
from test_examples import decode
from test_streaming import GET
from test_websocket import connect, echo, frame, read_frame
from test_wire import request


class Gate:
    def __init__(self):
        self.started = threading.Event()
        self.release = threading.Event()
        self.finished = threading.Event()

    def enter(self):
        if sysconfig.get_config_var("Py_GIL_DISABLED"):
            assert not sys._is_gil_enabled()
        self.started.set()

    async def wait(self):
        async with asyncio.timeout(8):
            while not self.release.is_set():
                await asyncio.sleep(0.01)


def adapters(gate, timeout):
    async def asgi(scope, receive, send):
        await receive()
        gate.enter()
        try:
            await gate.wait()
            await send({"type": "http.response.start", "status": 200,
                        "headers": [(b"content-length", b"2")]})
            await send({"type": "http.response.body", "body": b"ok"})
        finally:
            gate.finished.set()

    async def rsgi(scope, protocol):
        await protocol()
        gate.enter()
        try:
            await gate.wait()
            protocol.response_bytes(200, [("content-length", "2")], b"ok")
        finally:
            gate.finished.set()

    def wsgi(env, start):
        env["wsgi.input"].read()
        gate.enter()
        try:
            assert gate.release.wait(8)
            start("200 OK", [("Content-Length", "2")])
            return [b"ok"]
        finally:
            gate.finished.set()

    common = {"port": 0, "graceful_shutdown_timeout": timeout}
    return (
        Server(asgi, lifespan="off", max_tasks=2, **common),
        ThreadedServer(asgi, lifespan="off", workers=2, max_tasks=2, **common),
        RSGIServer(rsgi, workers=2, max_tasks=2, **common),
        WSGIServer(wsgi, workers=2, **common),
    )


async def wait_sealed(native):
    async with asyncio.timeout(3):
        while native.admission.accepting:
            await asyncio.sleep(0.01)


class GracefulShutdown(unittest.IsolatedAsyncioTestCase):
    async def test_admitted_http_finishes_after_seal_all_adapters(self):
        gate = Gate()
        for server in adapters(gate, 5):
            with self.subTest(adapter=type(server).__name__):
                gate.started.clear()
                gate.release.clear()
                gate.finished.clear()
                self.assertFalse(server.serving)
                await server.start()
                self.assertTrue(server.serving)
                native, address = server._server, server.address
                initial = native.admission
                pending = asyncio.create_task(request(address, GET))
                waiter = None
                try:
                    self.assertTrue(await asyncio.to_thread(gate.started.wait, 3))
                    self.assertEqual(native.admission.owned, 1)
                    waiter = asyncio.create_task(server.shutdown())
                    await wait_sealed(native)
                    self.assertFalse(server.serving)
                    self.assertFalse(native.application_drained)
                    self.assertTrue(initial.accepting)
                    self.assertFalse(native.admission.accepting)
                    self.assertEqual(decode(await asyncio.wait_for(
                        request(address, GET), 3))[0], 503)
                    self.assertEqual(native.admission.http_admitted, 1)
                    self.assertEqual(native.admission.http_rejected, 0)
                    self.assertFalse(pending.done())
                    waiter.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await waiter
                    gate.release.set()
                    self.assertEqual(decode(await asyncio.wait_for(pending, 3)), (200, b"ok"))
                    await asyncio.wait_for(server.shutdown(), 10)
                    self.assertFalse(server.serving)
                    self.assertTrue(gate.finished.is_set())
                    self.assertTrue(native.application_drained)
                    self.assertEqual(native.admission.owned, 0)
                    self.assertTrue(native.finished)
                    with self.assertRaises(OSError):
                        await asyncio.wait_for(asyncio.open_connection(*address), 1)
                finally:
                    gate.release.set()
                    if waiter is not None and not waiter.done():
                        await asyncio.gather(waiter, return_exceptions=True)
                    await asyncio.gather(pending, return_exceptions=True)
                    await server.shutdown()

    async def test_serving_observes_listener_not_capacity_all_adapters(self):
        gate = Gate()
        for server in adapters(gate, 0):
            with self.subTest(adapter=type(server).__name__):
                gate.started.clear()
                gate.release.clear()
                gate.finished.clear()
                self.assertFalse(server.serving)
                await server.start()
                self.assertTrue(server.serving)
                native, address = server._server, server.address
                active = [asyncio.create_task(request(address, GET)) for _ in range(2)]
                try:
                    async with asyncio.timeout(3):
                        while native.admission.owned != native.admission.capacity:
                            await asyncio.sleep(0.01)
                    self.assertTrue(server.serving)
                    gate.release.set()
                    for job in active:
                        self.assertEqual(decode(await asyncio.wait_for(job, 3)), (200, b"ok"))
                    await asyncio.to_thread(native.shutdown)
                    self.assertTrue(native.finished)
                    self.assertTrue(native.admission.accepting)
                    self.assertFalse(server.serving)
                    with self.assertRaises(OSError):
                        await asyncio.wait_for(asyncio.open_connection(*address), 1)
                finally:
                    gate.release.set()
                    await asyncio.gather(*active, return_exceptions=True)
                    await server.shutdown()
                self.assertFalse(server.serving)

    async def test_grace_deadline_then_existing_cancellation_all_adapters(self):
        gate = Gate()
        for server in adapters(gate, 0.25):
            with self.subTest(adapter=type(server).__name__):
                gate.started.clear()
                gate.release.clear()
                gate.finished.clear()
                await server.start()
                native, address = server._server, server.address
                pending = asyncio.create_task(request(address, GET))
                waiter = None
                try:
                    self.assertTrue(await asyncio.to_thread(gate.started.wait, 3))
                    start = asyncio.get_running_loop().time()
                    waiter = asyncio.create_task(server.shutdown())
                    try:
                        wire = await asyncio.wait_for(pending, 3)
                    except (ConnectionResetError, BrokenPipeError):
                        pass
                    else:
                        if wire:
                            self.assertIn(decode(wire)[0], (500, 503))
                    self.assertGreaterEqual(asyncio.get_running_loop().time() - start, 0.20)
                    self.assertFalse(native.admission.accepting)
                    # WSGI cannot be force-stopped: allow cooperative worker return.
                    gate.release.set()
                    await asyncio.wait_for(waiter, 10)
                    self.assertTrue(gate.finished.is_set())
                    self.assertTrue(native.application_drained)
                    self.assertEqual(native.admission.owned, 0)
                    self.assertTrue(native.finished)
                finally:
                    gate.release.set()
                    await asyncio.gather(pending, return_exceptions=True)
                    if waiter is not None:
                        await asyncio.gather(waiter, return_exceptions=True)
                    await server.shutdown()

    async def test_existing_websocket_remains_usable_until_close(self):
        server = Server(echo, lifespan="off", port=0, max_tasks=2,
                        graceful_shutdown_timeout=5)
        await server.start()
        native, address = server._server, server.address
        reader, writer, head = await connect(address)
        self.assertIn(b"101", head)
        waiter = asyncio.create_task(server.shutdown())
        try:
            await wait_sealed(native)
            r2, w2, denied = await connect(address)
            try:
                self.assertIn(b"503", denied)
            finally:
                w2.close()
                await w2.wait_closed()
            self.assertEqual(native.admission.websocket_admitted, 1)
            self.assertEqual(native.admission.websocket_rejected, 0)
            writer.write(frame(1, b"still active"))
            await writer.drain()
            self.assertEqual(await read_frame(reader), (1, b"still active"))
            payload = struct.pack("!H", 1000)
            writer.write(frame(8, payload))
            await writer.drain()
            self.assertEqual(await read_frame(reader), (8, payload))
            await asyncio.wait_for(waiter, 10)
            self.assertTrue(native.application_drained)
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except OSError:
                pass
            await server.shutdown()

    async def test_invalid_grace_values_rejected_before_start(self):
        for adapter in (Server, ThreadedServer, RSGIServer, WSGIServer):
            for value in (True, None, "1", -1, 61, float("inf"), float("nan"), 10**400):
                with self.subTest(adapter=adapter.__name__, value=value):
                    with self.assertRaises(ValueError):
                        adapter(lambda *_: None, graceful_shutdown_timeout=value)
