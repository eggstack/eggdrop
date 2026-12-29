import asyncio
import http.client
import io
import json
from pathlib import Path
import runpy
import unittest

from test_wire import request

EXAMPLES = Path(__file__).resolve().parents[1] / "examples"
GET = b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"


def decode(wire):
    class Socket:
        def makefile(self, *args, **kwargs):
            return io.BytesIO(wire)
    response = http.client.HTTPResponse(Socket())
    response.begin()
    return response.status, response.read()


class ExampleTest(unittest.IsolatedAsyncioTestCase):
    def factory(self, filename):
        return runpy.run_path(str(EXAMPLES / filename))["create_server"]

    async def test_hello(self):
        async with self.factory("hello.py")(port=0) as server:
            self.assertEqual(decode(await request(server.address, GET)),
                             (200, b"hello from EggDrop\n"))

    async def test_fastapi(self):
        async with self.factory("fastapi_app.py")(port=0) as server:
            status, body = decode(await request(server.address, GET))
            self.assertEqual(status, 200)
            self.assertEqual(json.loads(body), {"hello": "world"})
            payload = b'{"example":42}'
            wire = (b"POST /echo HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n"
                    b"Content-Type: application/json\r\nContent-Length: " +
                    str(len(payload)).encode() + b"\r\n\r\n" + payload)
            status, body = decode(await request(server.address, wire))
            self.assertEqual(status, 200)
            self.assertEqual(json.loads(body), {"example": 42})

    async def test_threaded_fastapi(self):
        async with self.factory("threaded_fastapi.py")(port=0) as server:
            replies = await asyncio.gather(*(request(server.address, GET) for _ in range(2)))
            for reply in replies:
                status, body = decode(reply)
                self.assertEqual(status, 200)
                self.assertEqual(json.loads(body), {"hello": "world"})

    async def test_flask(self):
        async with self.factory("flask_app.py")(port=0) as server:
            self.assertEqual(decode(await request(server.address, GET)),
                             (200, b"Hello from EggDrop"))
            payload = b"\x00\xffexample"
            wire = (b"POST /echo HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n"
                    b"Transfer-Encoding: chunked\r\n\r\n" +
                    f"{len(payload):x}\r\n".encode() + payload + b"\r\n0\r\n\r\n")
            self.assertEqual(decode(await request(server.address, wire)), (200, payload))

    async def test_rsgi(self):
        async with self.factory("rsgi_app.py")(port=0) as server:
            self.assertEqual(decode(await request(server.address, GET)),
                             (200, b"hello from RSGI\n"))
            wire = GET.replace(b"GET / ", b"GET /stream ")
            self.assertEqual(decode(await request(server.address, wire)),
                             (200, b"hello from EggDrop\n"))
            payload = b"rsgi-echo"
            wire = (b"POST /echo HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n"
                    b"Content-Length: " + str(len(payload)).encode() + b"\r\n\r\n" + payload)
            self.assertEqual(decode(await request(server.address, wire)), (200, payload))
