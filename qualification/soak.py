"""Bounded installed-wheel soak; metrics are observations, not benchmarks."""
import argparse
import asyncio
import http.client
import importlib.metadata
import io
import json
import os
from pathlib import Path
import platform
import statistics
import subprocess
import sys
import sysconfig
import threading
import time

import eggdrop
from eggdrop import Limits, RSGIServer, Server, ThreadedServer, WSGIServer

ADAPTERS = ("asgi", "threaded-asgi", "wsgi", "rsgi")
CONCURRENCY = 4
WARMUP = 8


def check_install():
    dist = importlib.metadata.distribution("eggdrop")
    native = Path(eggdrop._native.__file__).resolve()
    assert any(Path(dist.locate_file(file)).resolve() == native for file in dist.files or ())
    gil = bool(sysconfig.get_config_var("Py_GIL_DISABLED"))
    if gil:
        assert not sys._is_gil_enabled()
    return gil


class Work:
    def __init__(self):
        self.lock = threading.Lock()
        self.fast = threading.Event()
        self.slow = threading.Event()
        self.active = self.peak = self.completed = self.started = 0
        self.threads = set()

    def enter(self):
        if sysconfig.get_config_var("Py_GIL_DISABLED"):
            assert not sys._is_gil_enabled()
        with self.lock:
            self.active += 1
            self.started += 1
            self.peak = max(self.peak, self.active)
            self.threads.add(threading.get_ident())

    def leave(self):
        with self.lock:
            self.active -= 1
            self.completed += 1

    def counts(self):
        with self.lock:
            return self.active, self.peak, self.started, self.completed, len(self.threads)

    def gate(self, path):
        if path.startswith("/fast/"):
            return self.fast
        if path.startswith("/slow/"):
            return self.slow
        return None

    async def wait_async(self, path):
        gate = self.gate(path)
        if gate is not None:
            async with asyncio.timeout(8):
                while not gate.is_set():
                    await asyncio.sleep(0.005)

    def wait_sync(self, path):
        gate = self.gate(path)
        if gate is not None:
            assert gate.wait(8)


def create_server(interface, work):
    async def asgi(scope, receive, send):
        await receive()
        path = scope["path"]
        work.enter()
        try:
            await work.wait_async(path)
            body = path.encode()
            await send({"type": "http.response.start", "status": 200,
                        "headers": [(b"content-length", str(len(body)).encode())]})
            await send({"type": "http.response.body", "body": body})
        finally:
            work.leave()

    async def rsgi(scope, protocol):
        await protocol()
        path = scope.path
        work.enter()
        try:
            await work.wait_async(path)
            body = path.encode()
            protocol.response_bytes(200, [("content-length", str(len(body)))], body)
        finally:
            work.leave()

    def wsgi(env, start):
        env["wsgi.input"].read()
        path = env["PATH_INFO"]
        work.enter()
        try:
            work.wait_sync(path)
            body = path.encode()
            start("200 OK", [("Content-Length", str(len(body)))])
            return [body]
        finally:
            work.leave()

    common = dict(port=0, limits=Limits(max_connections=16),
                  graceful_shutdown_timeout=5)
    if interface == "asgi":
        return Server(asgi, lifespan="off", max_tasks=CONCURRENCY, **common)
    if interface == "threaded-asgi":
        return ThreadedServer(asgi, lifespan="off", workers=2, max_tasks=CONCURRENCY, **common)
    if interface == "rsgi":
        return RSGIServer(rsgi, workers=2, max_tasks=CONCURRENCY, **common)
    return WSGIServer(wsgi, workers=CONCURRENCY, **common)


async def request(address, path, expected, latency):
    started = time.monotonic()
    async with asyncio.timeout(10):
        reader, writer = await asyncio.open_connection(*address)
        try:
            writer.write(f"GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".encode())
            await writer.drain()
            chunks = bytearray()
            while chunk := await reader.read(4096):
                chunks.extend(chunk)
                assert len(chunks) <= 65536, "response exceeded fixture bound"
            wire = bytes(chunks)
        finally:
            writer.close()
            await writer.wait_closed()
    class Socket:
        def makefile(self, *args, **kwargs):
            return io.BytesIO(wire)
    response = http.client.HTTPResponse(Socket())
    response.begin()
    assert response.status == expected, (path, expected, response.status)
    body = response.read()
    if expected == 200:
        assert body == path.encode(), path
    latency.append((time.monotonic() - started) * 1000)


async def until(predicate, label, timeout=5):
    async with asyncio.timeout(timeout):
        while not predicate():
            await asyncio.sleep(0.005)
    assert predicate(), label


def process_metrics():
    result = {"rss_bytes": None, "peak_rss_bytes": None, "os_threads": None,
              "fd_count": None, "handle_count": None}
    if sys.platform.startswith("linux"):
        for line in Path("/proc/self/status").read_text().splitlines():
            key, _, value = line.partition(":")
            if key in ("VmRSS", "VmHWM"):
                result[{"VmRSS": "rss_bytes", "VmHWM": "peak_rss_bytes"}[key]] = int(value.split()[0]) * 1024
            elif key == "Threads":
                result["os_threads"] = int(value)
        result["fd_count"] = len(os.listdir("/proc/self/fd"))
    elif sys.platform == "darwin":
        import resource
        result["peak_rss_bytes"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        result["rss_bytes"] = int(subprocess.check_output(
            ["/bin/ps", "-o", "rss=", "-p", str(os.getpid())], text=True, timeout=3
        ).strip()) * 1024
    elif sys.platform == "win32":
        import ctypes
        from ctypes import wintypes
        class Counters(ctypes.Structure):
            _fields_ = [("cb", wintypes.DWORD), ("faults", wintypes.DWORD)] + [
                (name, ctypes.c_size_t) for name in (
                    "peak", "working", "quota_peak_paged", "quota_paged",
                    "quota_peak_nonpaged", "quota_nonpaged", "pagefile", "peak_pagefile"
                )
            ]
        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        psapi = ctypes.WinDLL("psapi", use_last_error=True)
        kernel.GetCurrentProcess.restype = wintypes.HANDLE
        kernel.GetProcessHandleCount.argtypes = (wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD))
        kernel.GetProcessHandleCount.restype = wintypes.BOOL
        psapi.GetProcessMemoryInfo.argtypes = (wintypes.HANDLE, ctypes.POINTER(Counters), wintypes.DWORD)
        psapi.GetProcessMemoryInfo.restype = wintypes.BOOL
        handle = kernel.GetCurrentProcess()
        info = Counters()
        info.cb = ctypes.sizeof(info)
        if psapi.GetProcessMemoryInfo(handle, ctypes.byref(info), info.cb):
            result["rss_bytes"], result["peak_rss_bytes"] = info.working, info.peak
        count = wintypes.DWORD()
        if kernel.GetProcessHandleCount(handle, ctypes.byref(count)):
            result["handle_count"] = count.value
    result["python_threads"] = len(threading.enumerate())
    result["client_loop_tasks"] = len(asyncio.all_tasks())
    return result


def worker_threads():
    return [thread.name for thread in threading.enumerate()
            if thread.name.startswith("eggdrop-")]


def latency_summary(values):
    if not values:
        return {"count": 0}
    ordered = sorted(values)
    return {"count": len(values), "p50_ms": round(statistics.median(values), 3),
            "p95_ms": round(ordered[(95 * len(ordered) + 99) // 100 - 1], 3),
            "max_ms": round(ordered[-1], 3)}


async def soak(interface, bursts, hold):
    ft = check_install()
    work = Work()
    server = create_server(interface, work)
    measurements = []
    latencies = {name: [] for name in ("warmup", "fast", "slow", "overload", "recovery", "drain", "sealed")}
    pending = []
    shutdown = None

    def sample(phase, native=None):
        result = {"phase": phase, **process_metrics(),
                  "application_active": work.counts()[0]}
        if native is not None:
            snapshot = native.admission
            result.update(admission_owned=snapshot.owned, admission_available=snapshot.available,
                          http_admitted=snapshot.http_admitted, http_rejected=snapshot.http_rejected)
        measurements.append(result)

    sample("process_baseline")
    assert not worker_threads()
    await server.start()
    native, address = server._server, server.address
    assert native.admission.capacity == CONCURRENCY
    try:
        for index in range(WARMUP):
            await request(address, f"/warm/{index}", 200, latencies["warmup"])
        await until(lambda: native.admission.owned == 0 and work.counts()[0] == 0,
                    "warmup drain")
        sample("warmup_idle", native)
        for index in range(bursts):
            work.fast.clear()
            work.slow.clear()
            fast = [asyncio.create_task(request(address, f"/fast/{index}/{idx}", 200,
                                                latencies["fast"])) for idx in range(2)]
            slow = [asyncio.create_task(request(address, f"/slow/{index}/{idx}", 200,
                                                latencies["slow"])) for idx in range(2)]
            pending = fast + slow
            await until(lambda: work.counts()[0] == CONCURRENCY, "four app entries")
            assert native.admission.owned == CONCURRENCY
            await request(address, f"/overload/{index}", 503, latencies["overload"])
            assert work.counts()[0] == CONCURRENCY
            if index in (0, bursts // 2, bursts - 1):
                sample(f"held_{index}", native)
            work.fast.set()
            await asyncio.gather(*fast)
            assert not any(task.done() for task in slow)
            await until(lambda: native.admission.owned == 2 and work.counts()[0] == 2,
                        "fast completed while slow held")
            await asyncio.sleep(hold)
            work.slow.set()
            await asyncio.gather(*slow)
            pending = []
            await until(lambda: native.admission.owned == 0 and work.counts()[0] == 0,
                        "burst cleanup")
            assert native.admission.available == CONCURRENCY
            await request(address, f"/recover/{index}", 200, latencies["recovery"])
            await until(lambda: native.admission.owned == 0 and work.counts()[0] == 0,
                        "recovery cleanup")
            assert native.admission.http_admitted == WARMUP + 5 * (index + 1)
            # EggServe's precommit service cap rejects before native app admission.
            assert native.admission.http_rejected == 0
            if index in (0, bursts // 2, bursts - 1):
                sample(f"idle_{index}", native)
        await asyncio.sleep(0.25)
        sample("idle_recovery", native)
        work.slow.clear()
        pending = [asyncio.create_task(request(address, "/slow/drain", 200, latencies["drain"]))]
        await until(lambda: work.counts()[0] == 1, "drain admitted")
        shutdown = asyncio.create_task(server.shutdown())
        await until(lambda: not native.admission.accepting, "admission seal")
        await request(address, "/sealed", 503, latencies["sealed"])
        assert not pending[0].done()
        work.slow.set()
        await asyncio.gather(*pending)
        pending = []
        await asyncio.wait_for(asyncio.shield(shutdown), 15)
        assert native.application_drained and native.finished and native.admission.owned == 0
        assert native.admission.http_admitted == WARMUP + 5 * bursts + 1
        assert native.admission.http_rejected == 0
        assert work.counts()[:4] == (0, CONCURRENCY, WARMUP + 5 * bursts + 1, WARMUP + 5 * bursts + 1)
        try:
            async with asyncio.timeout(2):
                _, writer = await asyncio.open_connection(*address)
        except OSError:
            pass
        else:
            writer.close()
            await writer.wait_closed()
            raise AssertionError("listener remained open")
        await until(lambda: not worker_threads(), "worker thread cleanup")
        sample("shutdown_idle", native)
        if ft:
            assert not sys._is_gil_enabled()
        return {"adapter": interface, "python": sys.version, "platform": platform.platform(),
                "free_threaded": ft, "wheel": importlib.metadata.version("eggdrop"),
                "concurrency": CONCURRENCY, "bursts": bursts, "slow_hold_seconds": hold,
                "expected_wire_503": len(latencies["overload"]) + len(latencies["sealed"]),
                "application_counts": work.counts(), "latency": {
                    key: latency_summary(value) for key, value in latencies.items()},
                "measurements": measurements, "unexpected_errors": 0}
    finally:
        work.fast.set()
        work.slow.set()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        if shutdown is not None:
            await asyncio.gather(shutdown, return_exceptions=True)
        await server.shutdown()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--adapter", choices=ADAPTERS, required=True)
    parser.add_argument("--bursts", type=int, default=20)
    parser.add_argument("--hold", type=float, default=0.15)
    args = parser.parse_args()
    if not 1 <= args.bursts <= 600 or not 0.01 <= args.hold <= 0.5:
        parser.error("bursts must be 1–600 and hold 0.01–0.5 seconds")
    started = time.monotonic()
    async def run():
        async with asyncio.timeout(60 + args.bursts * 2):
            return await soak(args.adapter, args.bursts, args.hold)
    record = asyncio.run(run())
    record["duration_seconds"] = round(time.monotonic() - started, 3)
    print(json.dumps(record, sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
