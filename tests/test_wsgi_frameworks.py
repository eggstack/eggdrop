"""Installed Django and stdlib WSGI compatibility over HTTP/1.1 sockets."""
import asyncio
import json
import sys
import sysconfig
import threading
import time
import unittest
from importlib.metadata import version
from contextlib import asynccontextmanager
from wsgiref.simple_server import WSGIRequestHandler, make_server

from django.http import HttpResponse, StreamingHttpResponse
from django.test import override_settings
from django.urls import path

from eggdrop import WSGIServer
from examples.django_app import create_app, create_server
from test_streaming import read_chunk
from test_wire import request
from test_wsgi import decode

GET = b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"


def get(path):
    return GET.replace(b"GET / ", b"GET " + path + b" ")


def post(path, payload):
    return (b"POST " + path + b" HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n"
            b"Content-Type: application/octet-stream\r\nContent-Length: " +
            str(len(payload)).encode() + b"\r\n\r\n" + payload)


def portable_wsgi(env, start):
    if env["PATH_INFO"] == "/echo":
        start("201 Created", [("Content-Type", "application/octet-stream")])
        yield env["wsgi.input"].read(int(env["CONTENT_LENGTH"]))
    elif env["PATH_INFO"] == "/stream":
        write = start("200 OK", [("Content-Type", "text/plain")])
        write(b"one")
        yield b"two"
        write(b"three")
        yield b"four"
    else:
        start("200 OK", [("Content-Type", "application/json"),
                         ("Set-Cookie", "a=1"), ("Set-Cookie", "b=2")])
        yield json.dumps({key: env[key] for key in (
            "REQUEST_METHOD", "PATH_INFO", "QUERY_STRING", "SERVER_PROTOCOL",
            "wsgi.url_scheme", "HTTP_HOST"
        )}, sort_keys=True).encode()


@asynccontextmanager
async def reference_server(app):
    class QuietHandler(WSGIRequestHandler):
        def log_message(self, *args):
            pass

    with make_server("127.0.0.1", 0, app, handler_class=QuietHandler) as server:
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            yield server.server_address
        finally:
            await asyncio.to_thread(server.shutdown)
            await asyncio.to_thread(thread.join, 5)
            if thread.is_alive():
                raise RuntimeError("reference server did not stop")


class WSGIFrameworkTest(unittest.IsolatedAsyncioTestCase):
    def assert_gil_unchanged(self):
        if sysconfig.get_config_var("Py_GIL_DISABLED"):
            self.assertFalse(sys._is_gil_enabled())

    async def test_django_example(self):
        self.assertEqual(version("django"), "6.1.4")
        self.assert_gil_unchanged()
        payload = b"\x00\xff" * 102400
        async with create_server(port=0) as server:
            status, _, body = decode(await request(server.address, GET))
            self.assertEqual((status, body), (200, b"Hello from EggDrop"))
            status, _, body = decode(await request(server.address, post(b"/echo", payload)))
            self.assertEqual((status, body), (200, payload))
            status, _, body = decode(await request(server.address, get(b"/stream")))
            self.assertEqual((status, body), (200, b"hello from EggDrop\n"))
        self.assert_gil_unchanged()

    async def test_django_live_stream_and_response_close(self):
        app = create_app()
        loop = asyncio.get_running_loop()
        release = threading.Event()
        closed = asyncio.Event()

        def stream_view(_request):
            def body():
                try:
                    yield b"first"
                    if not release.wait(5):
                        raise RuntimeError("test deadline")
                    yield b"second"
                finally:
                    loop.call_soon_threadsafe(closed.set)
            response = StreamingHttpResponse(body(), content_type="text/plain")
            response.set_cookie("one", "1")
            response.set_cookie("two", "2")
            return response

        with override_settings(ROOT_URLCONF=type("URLs", (), {
            "urlpatterns": [path("live", stream_view)],
        })):
            async with WSGIServer(app, port=0, workers=1) as server:
                reader, writer = await asyncio.open_connection(*server.address)
                try:
                    writer.write(get(b"/live"))
                    await writer.drain()
                    head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 3)
                    self.assertIn(b"200", head)
                    self.assertIn(b"set-cookie: one=1", head.lower())
                    self.assertIn(b"set-cookie: two=2", head.lower())
                    self.assertEqual(await read_chunk(reader), b"first")
                    self.assertFalse(closed.is_set())
                    release.set()
                    self.assertEqual(await read_chunk(reader), b"second")
                    self.assertEqual(await read_chunk(reader), b"")
                    await asyncio.wait_for(closed.wait(), 3)
                finally:
                    release.set()
                    writer.close()
                    await writer.wait_closed()
        self.assert_gil_unchanged()

    async def test_django_threaded_cpu_overlap(self):
        app = create_app()
        barrier = threading.Barrier(2, timeout=5)
        gil_disabled = bool(sysconfig.get_config_var("Py_GIL_DISABLED"))

        def cpu_view(_request):
            barrier.wait()
            begin = time.thread_time()
            wall_start = time.monotonic()
            while time.thread_time() - begin < 0.25:
                sum(i*i for i in range(100))
            return HttpResponse(json.dumps({
                "thread": threading.get_ident(), "cpu": time.thread_time() - begin,
                "start": wall_start, "end": time.monotonic(),
                "gil": sys._is_gil_enabled() if hasattr(sys, "_is_gil_enabled") else True,
            }), content_type="application/json")

        with override_settings(ROOT_URLCONF=type("URLs", (), {
            "urlpatterns": [path("cpu", cpu_view)],
        })):
            async with WSGIServer(app, port=0, workers=2) as server:
                results = await asyncio.gather(*(request(server.address, get(b"/cpu")) for _ in range(2)))
        decoded = [decode(result) for result in results]
        self.assertEqual([status for status, _, _ in decoded], [200, 200])
        stats = [json.loads(body) for _, _, body in decoded]
        self.assertEqual(len({item["thread"] for item in stats}), 2)
        cpu = sum(item["cpu"] for item in stats)
        elapsed = max(item["end"] for item in stats) - min(item["start"] for item in stats)
        ratio = cpu / elapsed
        print(f"Django WSGI CPU witness: gil={stats[0]['gil']} elapsed={elapsed:.3f}s cpu={cpu:.3f}s ratio={ratio:.3f}", flush=True)
        self.assertEqual({item["gil"] for item in stats}, {not gil_disabled})
        self.assertGreaterEqual(cpu, 0.5)
        if not gil_disabled:
            self.assertLess(ratio, 1.3)
        self.assert_gil_unchanged()

    async def test_stdlib_wsgi_reference(self):
        payload = b"\x00\xff" * 102400
        wires = [get(b"/a%20b?q=%2F&x="), post(b"/echo", payload), get(b"/stream")]

        async def exercise(address):
            results = []
            for wire in wires:
                status, headers, body = decode(await request(address, wire))
                results.append((status, headers.get("Content-Type"), headers.get_all("Set-Cookie"), body))
            return results

        async with reference_server(portable_wsgi) as address:
            reference = await exercise(address)
        async with WSGIServer(portable_wsgi, port=0, workers=2) as server:
            actual = await exercise(server.address)
        self.assertEqual(reference[0][:3], (200, "application/json", ["a=1", "b=2"]))
        self.assertEqual(reference[1], (201, "application/octet-stream", None, payload))
        self.assertEqual(reference[2], (200, "text/plain", None, b"onetwothreefour"))
        self.assertEqual(actual, reference)
        self.assert_gil_unchanged()
