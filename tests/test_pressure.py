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
        self.release = threading.Event()
        self.active = 0
        self.peak = 0

    def enter(self):
        if sysconfig.get_config_var("Py_GIL_DISABLED"):
            assert not sys._is_gil_enabled()
        with self.lock:
            self.active += 1
            self.peak = max(self.peak, self.active)
            if self.active == 2:
                self.started.set()

    def leave(self):
        with self.lock:
            self.active -= 1

    def reset(self):
        with self.lock:
            assert self.active == 0
            self.started.clear()
            self.release.clear()


def servers(gate):
    async def asgi(scope, receive, send):
        await receive()
        gate.enter()
        try:
            if scope["path"] == "/hold":
                assert await asyncio.to_thread(gate.release.wait, 8)
            await send({"type": "http.response.start", "status": 200})
            await send({"type": "http.response.body", "body": b"ok"})
        finally:
            gate.leave()

    async def rsgi(scope, protocol):
        await protocol()
        gate.enter()
        try:
            if scope.path == "/hold":
                assert await asyncio.to_thread(gate.release.wait, 8)
            protocol.response_bytes(200, [], b"ok")
        finally:
            gate.leave()

    def wsgi(env, start):
        env["wsgi.input"].read()
        gate.enter()
        try:
            if env["PATH_INFO"] == "/hold":
                assert gate.release.wait(8)
            start("200 OK", [])
            return [b"ok"]
        finally:
            gate.leave()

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


class BoundedPressure(unittest.IsolatedAsyncioTestCase):
    async def test_four_overload_recovery_waves_all_adapters(self):
        gate = Gate()
        hold = GET.replace(b"/ ", b"/hold ")
        for server in servers(gate):
            with self.subTest(adapter=type(server).__name__):
                gate.reset()
                gate.peak = 0
                async with server:
                    initial = server.admission
                    self.assertEqual((initial.capacity, initial.owned), (2, 0))
                    for wave in range(4):
                        gate.reset()
                        holders = [asyncio.create_task(request(server.address, hold))
                                   for _ in range(2)]
                        try:
                            self.assertTrue(await asyncio.to_thread(gate.started.wait, 3))
                            held = server.admission
                            self.assertEqual((held.owned, held.available), (2, 0))
                            self.assertEqual(held.http_admitted, wave * 3 + 2)
                            rejected = await asyncio.wait_for(asyncio.gather(
                                *(request(server.address, GET) for _ in range(3))
                            ), 3)
                            self.assertTrue(all(decode(wire)[0] == 503 for wire in rejected))
                            blocked = server.admission
                            self.assertEqual((blocked.owned, blocked.http_admitted,
                                              blocked.http_rejected),
                                             (2, wave * 3 + 2, (wave + 1) * 3))
                            self.assertTrue(all(not task.done() for task in holders))
                        finally:
                            gate.release.set()
                            replies = await asyncio.wait_for(asyncio.gather(*holders), 8)
                        self.assertEqual([decode(wire) for wire in replies], [(200, b"ok")] * 2)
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
