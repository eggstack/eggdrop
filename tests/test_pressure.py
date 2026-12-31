"""Repeated, bounded loopback pressure against the installed application adapters."""
import asyncio
import sys
import sysconfig
import threading
import unittest

from eggdrop import Limits, RSGIServer, Server, ThreadedServer, WSGIServer
from test_examples import decode
from test_streaming import GET
from test_wire import request


class Gate:
    def __init__(self):
        self.lock = threading.Lock()
        self.started = threading.Event()
        self.respond = threading.Event()
        self.cleanup_started = threading.Event()
        self.release = threading.Event()
        self.active = 0
        self.cleaning = 0
        self.peak = 0
        self.faults = 0

    def enter(self):
        if sysconfig.get_config_var("Py_GIL_DISABLED"):
            assert not sys._is_gil_enabled()
        with self.lock:
            self.active += 1
            self.peak = max(self.peak, self.active)
            if self.active == 2:
                self.started.set()

    def fault(self):
        with self.lock:
            self.faults += 1
        raise ValueError("synthetic-private-fault")

    def enter_cleanup(self):
        with self.lock:
            self.cleaning += 1
            if self.cleaning == 2:
                self.cleanup_started.set()

    def leave(self):
        with self.lock:
            self.active -= 1

    def reset(self):
        with self.lock:
            assert self.active == 0
            self.cleaning = 0
            self.started.clear()
            self.respond.clear()
            self.cleanup_started.clear()
            self.release.clear()


def servers(gate):
    async def asgi(scope, receive, send):
        await receive()
        gate.enter()
        hold = scope["path"] == "/hold"
        try:
            if scope["path"] == "/fault":
                assert await asyncio.to_thread(gate.respond.wait, 8)
                gate.fault()
            if hold:
                assert await asyncio.to_thread(gate.respond.wait, 8)
            await send({"type": "http.response.start", "status": 200,
                        "headers": [(b"content-length", b"2")]})
            await send({"type": "http.response.body", "body": b"ok"})
            if hold:
                gate.enter_cleanup()
                assert await asyncio.to_thread(gate.release.wait, 8)
        finally:
            gate.leave()

    async def rsgi(scope, protocol):
        await protocol()
        gate.enter()
        hold = scope.path == "/hold"
        try:
            if scope.path == "/fault":
                assert await asyncio.to_thread(gate.respond.wait, 8)
                gate.fault()
            if hold:
                assert await asyncio.to_thread(gate.respond.wait, 8)
            protocol.response_bytes(200, [("content-length", "2")], b"ok")
            if hold:
                gate.enter_cleanup()
                assert await asyncio.to_thread(gate.release.wait, 8)
        finally:
            gate.leave()

    class HoldBody:
        def __iter__(self):
            assert gate.respond.wait(8)
            yield b"ok"

        def close(self):
            try:
                gate.enter_cleanup()
                assert gate.release.wait(8)
            finally:
                gate.leave()

    def wsgi(env, start):
        env["wsgi.input"].read()
        gate.enter()
        if env["PATH_INFO"] == "/fault":
            try:
                assert gate.respond.wait(8)
                gate.fault()
            finally:
                gate.leave()
        start("200 OK", [("Content-Length", "2")])
        if env["PATH_INFO"] == "/hold":
            return HoldBody()
        gate.leave()
        return [b"ok"]

    limits = Limits(max_connections=16)
    return (
        Server(asgi, lifespan="off", port=0, max_tasks=2, limits=limits),
        ThreadedServer(asgi, lifespan="off", port=0, workers=2, max_tasks=2, limits=limits),
        RSGIServer(rsgi, port=0, workers=2, max_tasks=2, limits=limits),
        WSGIServer(wsgi, port=0, workers=2, limits=limits),
    )


async def drained(server):
    async with asyncio.timeout(3):
        while server.admission.owned:
            await asyncio.sleep(0.01)


async def read_held_response(reader):
    async with asyncio.timeout(3):
        head = await reader.readuntil(b"\r\n\r\n")
        assert head.startswith(b"HTTP/1.1 200")
        assert b"content-length: 2" in head.lower()
        assert await reader.readexactly(2) == b"ok"


class BoundedPressure(unittest.IsolatedAsyncioTestCase):
    async def test_four_overload_recovery_waves_all_adapters(self):
        gate = Gate()
        hold = GET.replace(b"/ ", b"/hold ").replace(b"Connection: close\r\n", b"")
        for server in servers(gate):
            with self.subTest(adapter=type(server).__name__):
                gate.reset()
                gate.peak = 0
                async with server:
                    initial = server.admission
                    self.assertEqual((initial.capacity, initial.owned), (2, 0))
                    for wave in range(4):
                        gate.reset()
                        holders = []
                        try:
                            for _ in range(2):
                                reader, writer = await asyncio.wait_for(
                                    asyncio.open_connection(*server.address), 3)
                                holders.append((reader, writer))
                                writer.write(hold)
                                await writer.drain()
                            self.assertTrue(await asyncio.to_thread(gate.started.wait, 3))
                            held = server.admission
                            self.assertEqual((held.owned, held.available), (2, 0))
                            self.assertEqual(held.http_admitted, wave * 3 + 2)

                            # Before response-start, EggServe's service cap rejects first.
                            rejected = await asyncio.wait_for(asyncio.gather(
                                *(request(server.address, GET) for _ in range(3))
                            ), 3)
                            self.assertTrue(all(decode(wire)[0] == 503 for wire in rejected))
                            blocked = server.admission
                            self.assertEqual((blocked.owned, blocked.http_admitted,
                                              blocked.http_rejected),
                                             (2, wave * 3 + 2, wave * 3))

                            # Complete both wire responses, but retain app ownership.
                            gate.respond.set()
                            await asyncio.gather(*(read_held_response(reader)
                                                   for reader, _ in holders))
                            self.assertTrue(await asyncio.to_thread(gate.cleanup_started.wait, 3))
                            self.assertEqual(server.admission.owned, 2)
                            rejected = await asyncio.wait_for(asyncio.gather(
                                *(request(server.address, GET) for _ in range(3))
                            ), 3)
                            self.assertTrue(all(decode(wire)[0] == 503 for wire in rejected))
                            blocked = server.admission
                            self.assertEqual((blocked.owned, blocked.http_admitted,
                                              blocked.http_rejected),
                                             (2, wave * 3 + 2, (wave + 1) * 3))
                        finally:
                            gate.respond.set()
                            gate.release.set()
                            for _, writer in holders:
                                writer.close()
                            for _, writer in holders:
                                try:
                                    await writer.wait_closed()
                                except OSError:
                                    pass
                        await drained(server)
                        self.assertEqual(decode(await asyncio.wait_for(
                            request(server.address, GET), 3)), (200, b"ok"))
                        await drained(server)
                        recovery = server.admission
                        self.assertEqual((recovery.owned, recovery.available), (0, 2))
                        self.assertEqual((recovery.http_admitted, recovery.http_rejected),
                                         ((wave + 1) * 3, (wave + 1) * 3))
                        self.assertEqual((recovery.websocket_admitted,
                                          recovery.websocket_rejected), (0, 0))
                    self.assertEqual((initial.http_admitted, initial.http_rejected), (0, 0))
                    self.assertEqual((gate.active, gate.peak), (0, 2))

    async def test_repeated_concurrent_faults_and_recovery_all_adapters(self):
        gate = Gate()
        fault = GET.replace(b"/ ", b"/fault ")
        for server in servers(gate):
            with self.subTest(adapter=type(server).__name__):
                gate.reset()
                gate.peak = 0
                gate.faults = 0
                async with server:
                    initial = server.admission
                    self.assertEqual((initial.capacity, initial.owned), (2, 0))
                    for wave in range(6):
                        gate.reset()
                        tasks = [asyncio.create_task(request(server.address, fault))
                                 for _ in range(2)]
                        try:
                            self.assertTrue(await asyncio.to_thread(gate.started.wait, 3))
                            held = server.admission
                            self.assertEqual((held.owned, held.available, held.http_admitted),
                                             (2, 0, wave * 3 + 2))
                        finally:
                            gate.respond.set()
                            replies = await asyncio.wait_for(
                                asyncio.gather(*tasks, return_exceptions=True), 5)
                        for wire in replies:
                            self.assertIsInstance(wire, bytes)
                            self.assertEqual(decode(wire)[0], 500)
                            self.assertNotIn(b"synthetic-private-fault", wire)
                        await drained(server)
                        self.assertEqual(gate.faults, (wave + 1) * 2)
                        self.assertEqual(decode(await asyncio.wait_for(
                            request(server.address, GET), 3)), (200, b"ok"))
                        await drained(server)
                        recovery = server.admission
                        self.assertEqual((recovery.owned, recovery.available), (0, 2))
                        self.assertEqual((recovery.http_admitted, recovery.http_rejected,
                                          recovery.websocket_admitted, recovery.websocket_rejected),
                                         ((wave + 1) * 3, 0, 0, 0))
                    self.assertEqual((initial.owned, initial.http_admitted), (0, 0))
                    self.assertEqual((gate.active, gate.peak), (0, 2))
