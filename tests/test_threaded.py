"""Multi-loop witnesses through the single real native H1 listener."""
import asyncio
from contextlib import asynccontextmanager
import importlib.util
import json
import os
import socket
import sys
import sysconfig
import threading
import time
import unittest

from eggdrop import ThreadedServer
from test_lifespan import reply, vacant_port
from test_wire import request

GET = b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
HOLD = GET.replace(b"GET / ", b"GET /hold ")


def body(wire):
    return wire.split(b"\r\n\r\n", 1)[1]


class ThreadedTest(unittest.IsolatedAsyncioTestCase):
    async def test_independent_factory_lifespan_and_single_listener(self):
        controls = asyncio.get_running_loop()
        ready, gate = asyncio.Event(), threading.Event()
        lock = threading.Lock()
        starts, stops, factories = [], [], []

        def factory():
            ident = (threading.get_ident(), id(asyncio.get_running_loop()))
            with lock:
                factories.append(ident)

            async def app(scope, receive, send):
                self.assertEqual(ident, (threading.get_ident(), id(asyncio.get_running_loop())))
                if scope["type"] == "lifespan":
                    self.assertEqual((await receive())["type"], "lifespan.startup")
                    scope["state"].update(items=[], count=0)
                    with lock:
                        starts.append(ident)
                        if len(starts) == 2:
                            controls.call_soon_threadsafe(ready.set)
                    self.assertTrue(await asyncio.to_thread(gate.wait, 6))
                    await send({"type": "lifespan.startup.complete"})
                    self.assertEqual((await receive())["type"], "lifespan.shutdown")
                    with lock:
                        stops.append(ident)
                    await send({"type": "lifespan.shutdown.complete"})
                else:
                    self.assertEqual(scope["state"]["count"], 0)
                    scope["state"]["count"] += 1
                    scope["state"]["items"].append(1)
                    result = [*ident, len(scope["state"]["items"])]
                    await reply(send, json.dumps(result).encode())
            return app

        port = vacant_port()
        server = ThreadedServer(factory, workers=2, app_factory=True, port=port, max_tasks=4)
        startup = asyncio.create_task(server.start())
        try:
            await asyncio.wait_for(ready.wait(), 4)
            with self.assertRaises(OSError):
                await asyncio.open_connection("127.0.0.1", port)
            gate.set()
            await asyncio.wait_for(startup, 5)
            self.assertEqual(server.address[1], port)
            pairs = []
            for _ in range(2):
                replies = await asyncio.gather(*(request(server.address, GET) for _ in range(2)))
                pairs.append([json.loads(body(wire)) for wire in replies])
            self.assertEqual(len({tuple(row[:2]) for row in pairs[0]}), 2)
            self.assertEqual({tuple(row[:2]) for row in pairs[0]}, set(factories))
            self.assertEqual([row[2] for row in pairs[0]], [1, 1])
            self.assertEqual([row[2] for row in pairs[1]], [2, 2])
            self.assertEqual(len({row[0] for row in pairs[0]}), 2)
            self.assertEqual(len({row[1] for row in pairs[0]}), 2)
        finally:
            gate.set()
            if not startup.done():
                startup.cancel()
                await asyncio.gather(startup, return_exceptions=True)
            await server.shutdown()
        self.assertCountEqual(starts, stops)
        self.assertEqual(len(stops), 2)
        self.assertTrue(all(not w.thread.is_alive() for w in server._workers))

    async def test_global_capacity_and_recovery(self):
        control = asyncio.get_running_loop()
        admitted = asyncio.Event()
        lock = threading.Lock()
        loops = []
        releases = []
        active = peak = 0

        async def app(scope, receive, send):
            nonlocal active, peak
            if scope["path"] == "/hold":
                local = asyncio.Event()
                with lock:
                    loops.append(threading.get_ident())
                    releases.append((asyncio.get_running_loop(), local))
                    active += 1
                    peak = max(peak, active)
                    if active == 2:
                        control.call_soon_threadsafe(admitted.set)
                try:
                    await local.wait()
                finally:
                    with lock:
                        active -= 1
            await reply(send)

        async with ThreadedServer(app, workers=2, max_tasks=2, lifespan="off", port=0) as server:
            jobs = [asyncio.create_task(request(server.address, HOLD)) for _ in range(2)]
            try:
                await asyncio.wait_for(admitted.wait(), 4)
                self.assertEqual(len(set(loops)), 2)
                self.assertIn(b"503", await request(server.address, GET))
            finally:
                with lock:
                    for loop, event in releases:
                        loop.call_soon_threadsafe(event.set)
                self.assertTrue(all(b"200" in wire for wire in await asyncio.gather(*jobs)))
            self.assertIn(b"200", await request(server.address, GET))
        self.assertEqual(peak, 2)
        self.assertEqual(active, 0)

    async def test_parallel_request_and_response_streams(self):
        barrier = threading.Barrier(2)

        async def app(scope, receive, send):
            data = bytearray()
            while True:
                event = await receive()
                self.assertEqual(event["type"], "http.request")
                data.extend(event["body"])
                if not event["more_body"]:
                    break
            await asyncio.to_thread(barrier.wait, 4)
            await send({
                "type": "http.response.start", "status": 200,
                "headers": [
                    (b"content-length", str(len(data)).encode()),
                    (b"x-worker", str(threading.get_ident()).encode()),
                ],
            })
            await send({"type": "http.response.body", "body": bytes(data[:16]), "more_body": True})
            await send({"type": "http.response.body", "body": bytes(data[16:])})

        def upload(data):
            return (
                b"POST / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: "
                + str(len(data)).encode() + b"\r\n\r\n" + data
            )

        payloads = [bytes(range(256)) * 800, bytes(reversed(range(256))) * 800]
        async with ThreadedServer(app, workers=2, max_tasks=2, lifespan="off", port=0) as server:
            replies = await asyncio.gather(*(request(server.address, upload(data)) for data in payloads))
        self.assertEqual([body(wire) for wire in replies], payloads)
        workers = [
            next(line for line in wire.split(b"\r\n\r\n", 1)[0].split(b"\r\n")
                 if line.lower().startswith(b"x-worker:"))
            for wire in replies
        ]
        self.assertEqual(len(set(workers)), 2)

    async def test_concurrent_shutdown_survives_canceled_observer(self):
        control = asyncio.get_running_loop()
        entered, release = asyncio.Event(), threading.Event()
        lock = threading.Lock()
        shutdowns = []

        async def app(scope, receive, send):
            await receive()
            await send({"type": "lifespan.startup.complete"})
            await receive()
            with lock:
                shutdowns.append(threading.get_ident())
                if len(shutdowns) == 2:
                    control.call_soon_threadsafe(entered.set)
            self.assertTrue(await asyncio.to_thread(release.wait, 6))
            await send({"type": "lifespan.shutdown.complete"})

        server = ThreadedServer(app, workers=2, port=0)
        await server.start()
        first = asyncio.create_task(server.shutdown())
        try:
            await asyncio.wait_for(entered.wait(), 4)
            second = asyncio.create_task(server.shutdown())
            first.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await first
            self.assertFalse(second.done())
            release.set()
            await second
        finally:
            release.set()
            await server.shutdown()
        self.assertEqual(len(set(shutdowns)), 2)
        self.assertEqual(len(shutdowns), 2)
        self.assertTrue(all(not w.thread.is_alive() for w in server._workers))

    async def test_partial_start_failure_cleans_ready_worker(self):
        lock, acknowledged = threading.Lock(), threading.Event()
        factories, stopped = [], []

        def factory():
            with lock:
                index = len(factories)
                factories.append(index)

            async def app(scope, receive, send):
                self.assertEqual(scope["type"], "lifespan")
                await receive()
                if index == 0:
                    await send({"type": "lifespan.startup.complete"})
                    acknowledged.set()
                    self.assertEqual((await receive())["type"], "lifespan.shutdown")
                    stopped.append(index)
                    await send({"type": "lifespan.shutdown.complete"})
                else:
                    self.assertTrue(await asyncio.to_thread(acknowledged.wait, 3))
                    await send({"type": "lifespan.startup.failed", "message": "worker fault"})
            return app

        port = vacant_port()
        server = ThreadedServer(factory, app_factory=True, workers=2, port=port, lifespan="on")
        with self.assertRaisesRegex(RuntimeError, "worker fault"):
            await server.start()
        with self.assertRaises(OSError):
            await asyncio.open_connection("127.0.0.1", port)
        self.assertEqual(stopped, [0])
        self.assertTrue(all(not w.thread.is_alive() for w in server._workers))

    async def test_cancel_startup_cleans_threads(self):
        control = asyncio.get_running_loop()
        two_started = asyncio.Event()
        lock = threading.Lock()
        started, finalized = [], []

        async def app(scope, receive, send):
            await receive()
            with lock:
                started.append(threading.get_ident())
                if len(started) == 2:
                    control.call_soon_threadsafe(two_started.set)
            try:
                await asyncio.Event().wait()
            finally:
                with lock:
                    finalized.append(threading.get_ident())

        server = ThreadedServer(app, workers=2, port=0, lifespan="on")
        startup = asyncio.create_task(server.start())
        await asyncio.wait_for(two_started.wait(), 4)
        startup.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await asyncio.wait_for(startup, 6)
        self.assertCountEqual(started, finalized)
        self.assertTrue(all(not w.thread.is_alive() for w in server._workers))

    async def test_bind_failure_cleans_all_worker_lifespans(self):
        lock = threading.Lock()
        stopped = []

        async def app(scope, receive, send):
            await receive()
            await send({"type": "lifespan.startup.complete"})
            await receive()
            with lock:
                stopped.append(threading.get_ident())
            await send({"type": "lifespan.shutdown.complete"})

        with socket.socket() as held:
            held.bind(("127.0.0.1", 0))
            held.listen(1)
            server = ThreadedServer(app, workers=2, port=held.getsockname()[1])
            with self.assertRaises(Exception):
                await server.start()
        self.assertEqual(len(set(stopped)), 2)
        self.assertTrue(all(not w.thread.is_alive() for w in server._workers))

    async def test_uncooperative_http_task_retains_owner_until_retry(self):
        release = threading.Event()
        control = asyncio.get_running_loop()
        cleaning = asyncio.Event()
        lock = threading.Lock()
        stopped, handling = [], []

        async def app(scope, receive, send):
            ident = threading.get_ident()
            if scope["type"] == "lifespan":
                await receive()
                await send({"type": "lifespan.startup.complete"})
                await receive()
                with lock:
                    stopped.append(ident)
                await send({"type": "lifespan.shutdown.complete"})
            else:
                with lock:
                    handling.append(ident)
                await reply(send)
                control.call_soon_threadsafe(cleaning.set)
                while not release.is_set():
                    try:
                        await asyncio.sleep(0.01)
                    except asyncio.CancelledError:
                        continue

        server = ThreadedServer(app, workers=2, max_tasks=2, port=0)
        await server.start()
        try:
            self.assertTrue((await request(server.address, GET)).endswith(b"ok"))
            await asyncio.wait_for(cleaning.wait(), 3)
            with self.assertRaisesRegex(RuntimeError, "HTTP application tasks did not drain"):
                await server.shutdown()
            self.assertNotIn(handling[0], stopped)
            self.assertEqual(len(stopped), 1)
            self.assertEqual(sum(w.thread.is_alive() for w in server._workers), 1)
        finally:
            release.set()
            await server.shutdown()
        self.assertEqual(len(set(stopped)), 2)
        self.assertTrue(all(not w.thread.is_alive() for w in server._workers))

    async def test_unexpected_lifespan_exit_stops_listener(self):
        control = asyncio.get_running_loop()
        registered = asyncio.Event()
        lock = threading.Lock()
        workers = []

        async def app(scope, receive, send):
            if scope["type"] == "lifespan":
                await receive()
                event = asyncio.Event()
                with lock:
                    workers.append((asyncio.get_running_loop(), event))
                    if len(workers) == 2:
                        control.call_soon_threadsafe(registered.set)
                await send({"type": "lifespan.startup.complete"})
                wait = asyncio.create_task(event.wait())
                command = asyncio.create_task(receive())
                try:
                    done, _ = await asyncio.wait({wait, command}, return_when=asyncio.FIRST_COMPLETED)
                    if command in done:
                        await send({"type": "lifespan.shutdown.complete"})
                finally:
                    wait.cancel()
                    command.cancel()
                    await asyncio.gather(wait, command, return_exceptions=True)
            else:
                await reply(send)

        server = ThreadedServer(app, workers=2, port=0)
        await server.start()
        addr = server.address
        await asyncio.wait_for(registered.wait(), 3)
        loop, event = workers[0]
        loop.call_soon_threadsafe(event.set)
        for _ in range(100):
            if server._shutdown_task is not None:
                break
            await asyncio.sleep(0.01)
        self.assertIsNotNone(server._shutdown_task)
        with self.assertRaisesRegex(RuntimeError, "lifespan exited"):
            await server.shutdown()
        with self.assertRaises(OSError):
            await asyncio.open_connection(*addr)
        self.assertTrue(all(not w.thread.is_alive() for w in server._workers))

    @unittest.skipUnless(importlib.util.find_spec("fastapi"), "optional FastAPI not installed")
    async def test_fastapi_factory_owns_lifespan_state_per_loop(self):
        from fastapi import FastAPI, Request

        lock = threading.Lock()
        completed = []

        def factory():
            @asynccontextmanager
            async def lifespan(app):
                identity = threading.get_ident()
                yield {"worker": identity, "items": []}
                with lock:
                    completed.append(identity)

            application = FastAPI(lifespan=lifespan)

            @application.get("/")
            async def endpoint(request: Request):
                request.state.items.append(1)
                return {
                    "owner": request.state.worker,
                    "actual": threading.get_ident(),
                    "count": len(request.state.items),
                }

            return application

        async with ThreadedServer(factory, workers=2, app_factory=True, port=0) as server:
            responses = await asyncio.gather(*(request(server.address, GET) for _ in range(2)))
        values = [json.loads(body(wire)) for wire in responses]
        self.assertEqual(len({value["owner"] for value in values}), 2)
        self.assertTrue(all(value["owner"] == value["actual"] and value["count"] == 1 for value in values))
        self.assertCountEqual(completed, [value["owner"] for value in values])
        if hasattr(sys, "_is_gil_enabled") and sysconfig.get_config_var("Py_GIL_DISABLED"):
            self.assertFalse(sys._is_gil_enabled())

    async def test_cpu_overlap_witness(self):
        barrier = threading.Barrier(2)

        async def app(scope, receive, send):
            # Deliberately CPU-bound pure Python on serving threads. A latch
            # makes the two work intervals concurrent, and thread CPU time
            # distinguishes actual compute overlap from sleeping/async I/O.
            barrier.wait(timeout=4)
            start = time.perf_counter()
            cpu = time.thread_time()
            value = 1
            while time.thread_time() - cpu < 0.30:
                for i in range(5000):
                    value = (value * 33 + i) & 0xFFFF
            total_cpu = time.thread_time() - cpu
            end = time.perf_counter()
            await reply(send, json.dumps([
                threading.get_ident(), start, end, total_cpu, value
            ]).encode())

        async with ThreadedServer(app, workers=2, max_tasks=2, lifespan="off", port=0) as server:
            replies = await asyncio.gather(*(request(server.address, GET) for _ in range(2)))
        values = [json.loads(body(wire)) for wire in replies]
        self.assertEqual(len({row[0] for row in values}), 2)
        elapsed = max(row[2] for row in values) - min(row[1] for row in values)
        ratio = sum(row[3] for row in values) / elapsed
        self.assertGreaterEqual(sum(row[3] for row in values), 0.60)
        gil = getattr(sys, "_is_gil_enabled", lambda: True)()
        affinity = len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None
        print(f"CPU witness: gil={gil} affinity={affinity} elapsed={elapsed:.3f}s "
              f"cpu={sum(row[3] for row in values):.3f}s ratio={ratio:.3f}", flush=True)
        if not gil:
            self.assertFalse(sys._is_gil_enabled())
        # No platform-independent performance assertion: a single-core
        # runner can verify correctness but cannot establish CPU overlap.
        if gil:
            self.assertLess(ratio, 1.3)

    def test_invalid_limits(self):
        async def app(scope, receive, send):
            pass
        for options in ({"workers": 0}, {"workers": 3, "max_tasks": 2},
                        {"max_tasks": 257}, {"host": "0.0.0.0"}, {"port": -1}):
            with self.subTest(options=options), self.assertRaises(ValueError):
                ThreadedServer(app, **options)
