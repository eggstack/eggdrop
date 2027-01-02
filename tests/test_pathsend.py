"""ASGI path-send over the actual descriptor-backed HTTP response path."""
import asyncio
import os
from pathlib import Path
import sys
import sysconfig
import tempfile
import threading
import unittest
from unittest.mock import patch

from eggdrop import Limits, Server, ThreadedServer
from test_wire import request

GET = b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"


def response(wire):
    head, body = wire.split(b"\r\n\r\n", 1)
    return int(head.split(b" ", 2)[1]), head.lower(), body


class PathSendTest(unittest.IsolatedAsyncioTestCase):
    async def test_file_body_head_and_unsupported_input(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "file"
            payload = bytes(range(256)) * 4097
            path.write_bytes(payload)
            if hasattr(os, "mkfifo"):
                os.mkfifo(path.with_name("fifo"))

            refused = []

            async def app(scope, receive, send):
                self.assertEqual(scope["extensions"], {"http.response.pathsend": {}})
                name = scope["path"]
                selected = {
                    "/missing": str(path.with_name("missing")),
                    "/directory": directory,
                    "/relative": "file",
                    "/fifo": str(path.with_name("fifo")),
                }.get(name, str(path))
                headers = [(b"content-type", b"application/octet-stream"),
                           (b"set-cookie", b"a=1"), (b"set-cookie", b"b=2")]
                if name == "/bad-length":
                    headers.append((b"content-length", b"1"))
                if name == "/duplicate-length":
                    headers += [(b"content-length", b"1"), (b"content-length", b"1")]
                if name == "/before-start":
                    with self.assertRaises(RuntimeError):
                        await send({"type": "http.response.pathsend", "path": selected})
                await send({"type": "http.response.start", "status": 204 if name == "/body-forbidden" else 200, "headers": headers})
                if name == "/mix":
                    await send({"type": "http.response.body", "body": b"", "more_body": True})
                    with self.assertRaises(RuntimeError):
                        await send({"type": "http.response.pathsend", "path": selected})
                    await send({"type": "http.response.body", "body": b"ordinary"})
                    return
                await send({"type": "http.response.pathsend", "path": selected})
                with self.assertRaises((OSError, RuntimeError)):
                    await send({"type": "http.response.pathsend", "path": str(path)})
                refused.append("twice")
                with self.assertRaises((OSError, RuntimeError)):
                    await send({"type": "http.response.body", "body": b"extra"})
                refused.append("mixed")

            async with Server(app, port=0, lifespan="off",
                              limits=Limits(max_buffered_response_bytes=64)) as server:
                code, head, body = response(await request(server.address, GET))
                self.assertEqual((code, body), (200, payload))
                self.assertIn(b"content-length: " + str(len(payload)).encode(), head)
                self.assertIn(b"set-cookie: a=1", head)
                self.assertIn(b"set-cookie: b=2", head)
                code, head, body = response(await request(server.address, GET.replace(b"GET ", b"HEAD ", 1)))
                self.assertEqual((code, body), (200, b""))
                self.assertIn(b"content-length: " + str(len(payload)).encode(), head)
                code, head, body = response(await request(server.address, GET.replace(b" / ", b" /before-start ")))
                self.assertEqual((code, body), (200, payload))
                code, head, body = response(await request(server.address, GET.replace(b"GET / ", b"HEAD /mix ")))
                self.assertEqual((code, body), (200, b""))
                self.assertIn(b"content-length: 8", head)
                code, _, body = response(await request(server.address, GET.replace(b" / ", b" /body-forbidden ")))
                self.assertEqual((code, body), (204, b""))
                cases = [b"/missing", b"/directory", b"/relative", b"/bad-length", b"/duplicate-length"]
                if hasattr(os, "mkfifo"):
                    cases.append(b"/fifo")
                for case in cases:
                    with self.subTest(path=case):
                        code, _, body = response(await request(server.address, GET.replace(b" / ", b" " + case + b" ")))
                        self.assertEqual(code, 500)
                        self.assertNotIn(str(path).encode(), body)
                self.assertEqual(response(await request(server.address, GET))[0], 200)
                async with asyncio.timeout(5):
                    while server.admission.owned:
                        await asyncio.sleep(0.01)
                self.assertEqual(refused, ["twice", "mixed"] * 5)

    async def test_starlette_file_response_on_both_workers(self):
        from starlette.responses import FileResponse

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "sample"
            path.write_bytes(b"starlette pathsend")
            seen = []

            async def app(scope, receive, send):
                async def record(event):
                    if event["type"] == "http.response.pathsend":
                        seen.append(event["type"])
                    await send(event)
                await FileResponse(str(path))(scope, receive, record)

            for factory in (Server, ThreadedServer):
                async with factory(app, port=0, lifespan="off",
                                   limits=Limits(max_buffered_response_bytes=1)) as server:
                    code, _, body = response(await request(server.address, GET))
                    self.assertEqual((code, body), (200, b"starlette pathsend"))
                    code, _, body = response(await request(server.address, GET.replace(b"GET ", b"HEAD ", 1)))
                    self.assertEqual((code, body), (200, b""))
            self.assertEqual(seen, ["http.response.pathsend"] * 2)
            if sysconfig.get_config_var("Py_GIL_DISABLED"):
                self.assertFalse(sys._is_gil_enabled())

    async def test_disconnect_retains_admission_until_owned_file_open_finishes(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "sample"
            path.write_bytes(b"file")
            gate = threading.Event()
            entered = asyncio.Event()
            cancel_attempted = asyncio.Event()
            loop = asyncio.get_running_loop()
            original = asyncio.to_thread

            async def gated(fn, *args, **kwargs):
                if getattr(fn, "__name__", "") != "complete_file":
                    return await original(fn, *args, **kwargs)
                def worker():
                    loop.call_soon_threadsafe(entered.set)
                    if not gate.wait(5):
                        raise RuntimeError("file gate timed out")
                    return fn(*args, **kwargs)
                return await original(worker)

            async def app(scope, receive, send):
                await send({"type": "http.response.start", "status": 200, "headers": []})
                if scope["path"] == "/":
                    sending = asyncio.create_task(send({"type": "http.response.pathsend", "path": str(path)}))
                    await entered.wait()
                    sending.cancel()
                    cancel_attempted.set()
                    with self.assertRaises(asyncio.CancelledError):
                        await sending
                else:
                    await send({"type": "http.response.body", "body": b"ok"})

            with patch("eggdrop.asyncio.to_thread", new=gated):
                async with Server(app, port=0, lifespan="off", max_tasks=1) as server:
                    reader, writer = await asyncio.open_connection(*server.address)
                    try:
                        writer.write(GET)
                        await writer.drain()
                        await asyncio.wait_for(cancel_attempted.wait(), 2)
                        writer.close()
                        await writer.wait_closed()
                        self.assertEqual(server.admission.owned, 1)
                        health = GET.replace(b" / ", b" /health ")
                        self.assertEqual(response(await request(server.address, health))[0], 503)
                        gate.set()
                        async with asyncio.timeout(5):
                            while server.admission.owned:
                                await asyncio.sleep(0.01)
                        self.assertEqual(response(await request(server.address, health))[0], 200)
                    finally:
                        gate.set()
                        writer.close()
                        await writer.wait_closed()
