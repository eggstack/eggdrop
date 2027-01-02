"""Application fixture imported by the installed foreground CLI subprocess."""
import asyncio
import json
import os
from pathlib import Path
import signal
import sys
import sysconfig
import threading
import time

import eggdrop


_LOCK = threading.Lock()
_FT = bool(sysconfig.get_config_var("Py_GIL_DISABLED"))


def gil_enabled():
    return sys._is_gil_enabled() if hasattr(sys, "_is_gil_enabled") else True


_IMPORT_GIL = gil_enabled()


def stamp(event):
    with _LOCK:
        with Path(os.environ["EGGDROP_TEST_EVENTS"]).open("a", encoding="utf-8") as file:
            file.write(event + "\n")


stamp("import")


def payload(interface):
    return json.dumps({
        "interface": interface,
        "free_threaded": _FT,
        "gil_at_import": _IMPORT_GIL,
        "gil_at_request": gil_enabled(),
    }).encode()


async def wait_for_drain_release():
    gate = Path(os.environ["EGGDROP_TEST_RELEASE"])
    async with asyncio.timeout(8):
        while not gate.exists():
            await asyncio.sleep(0.01)


def wait_for_wsgi_drain_release():
    gate = Path(os.environ["EGGDROP_TEST_RELEASE"])
    deadline = time.monotonic() + 8
    while not gate.exists():
        if time.monotonic() >= deadline:
            raise TimeoutError("fixture release not signaled")
        time.sleep(0.01)


async def asgi(scope, receive, send):
    if scope["type"] == "lifespan":
        assert (await receive())["type"] == "lifespan.startup"
        stamp("asgi-start")
        await send({"type": "lifespan.startup.complete"})
        assert (await receive())["type"] == "lifespan.shutdown"
        stamp("asgi-stop")
        stamp(f"asgi-stop-thread:{threading.get_ident()}")
        await send({"type": "lifespan.shutdown.complete"})
        return
    while True:
        event = await receive()
        if event["type"] != "http.request":
            return
        if not event["more_body"]:
            break
    draining = scope["path"] == "/drain"
    if draining:
        stamp("drain-enter")
    try:
        if draining:
            await wait_for_drain_release()
        await send({"type": "http.response.start", "status": 200,
                    "headers": [(b"content-type", b"application/json")]})
        await send({"type": "http.response.body", "body": payload("asgi")})
    finally:
        if draining:
            stamp("drain-return")
            stamp(f"drain-return-thread:{threading.get_ident()}")


async def unexpected_worker_stop(scope, receive, send):
    await asgi(scope, receive, send)
    if scope["type"] == "http":
        stamp(f"request-thread:{threading.get_ident()}")
        if scope["path"] == "/stop-worker":
            stamp("worker-stop")
            asyncio.get_running_loop().stop()


def asgi_factory():
    stamp("asgi-factory")
    return asgi


class RSGIApp:
    def __rsgi_init__(self, loop):
        stamp("rsgi-start")

    def __rsgi_del__(self, loop):
        stamp("rsgi-stop")
        stamp(f"rsgi-stop-thread:{threading.get_ident()}")

    async def __rsgi__(self, scope, protocol):
        await protocol()
        draining = scope.path == "/drain"
        if draining:
            stamp("drain-enter")
        try:
            if draining:
                await wait_for_drain_release()
            protocol.response_bytes(200, [("content-type", "application/json")], payload("rsgi"))
        finally:
            if draining:
                stamp("drain-return")
                stamp(f"drain-return-thread:{threading.get_ident()}")


def rsgi_factory():
    stamp("rsgi-factory")
    return RSGIApp()


class Applications:
    rsgi = RSGIApp()


apps = Applications()


def wsgi(env, start):
    env["wsgi.input"].read()
    if env["PATH_INFO"] == "/drain":
        stamp("drain-enter")
        def body():
            try:
                wait_for_wsgi_drain_release()
                start("200 OK", [("Content-Type", "application/json")])
                yield payload("wsgi")
            finally:
                stamp("drain-return")
                stamp(f"drain-return-thread:{threading.get_ident()}")
        return body()
    start("200 OK", [("Content-Type", "application/json")])
    return [payload("wsgi")]


async def start_failure(scope, receive, send):
    await receive()
    stamp("start-failure")
    await send({"type": "lifespan.startup.failed", "message": "fixture startup failure"})


async def stop_failure(scope, receive, send):
    if scope["type"] == "lifespan":
        await receive()
        await send({"type": "lifespan.startup.complete"})
        await receive()
        stamp("stop-failure")
        await send({"type": "lifespan.shutdown.failed", "message": "fixture shutdown failure"})
        return
    await asgi(scope, receive, send)


async def delayed_start(scope, receive, send):
    await receive()
    stamp("startup-wait")
    try:
        await asyncio.Event().wait()
    finally:
        stamp("startup-cancelled")


_crash = None


async def unexpected_lifespan_exit(scope, receive, send):
    global _crash
    if scope["type"] == "lifespan":
        _crash = asyncio.Event()
        await receive()
        await send({"type": "lifespan.startup.complete"})
        await _crash.wait()
        return
    await asgi(scope, receive, send)
    _crash.set()


def uncooperative_wsgi(env, start):
    if env["PATH_INFO"] == "/hold":
        stamp("worker-wait")
        gate = Path(os.environ["EGGDROP_TEST_RELEASE"])
        deadline = time.monotonic() + 20
        while not gate.exists() and time.monotonic() < deadline:
            time.sleep(0.05)
        stamp("worker-return")
    start("200 OK", [])
    return [payload("wsgi")]


def _monitor_stop():
    stop = Path(os.environ["EGGDROP_TEST_STOP"])
    deadline = time.monotonic() + 60
    while not stop.exists() and time.monotonic() < deadline:
        time.sleep(0.05)
    if stop.exists():
        signal.raise_signal(signal.SIGINT)


# Windows hosted runners do not always provide a shared console.
if os.name == "nt":
    threading.Thread(target=_monitor_stop, daemon=True).start()


async def rsgi2(scope, proto):
    if scope.rsgi_version != "2.0":
        raise AssertionError("wrong RSGI version")
    await proto.read()
    proto.write_bytes(200, [("content-type", "application/json")], payload("rsgi2"))
