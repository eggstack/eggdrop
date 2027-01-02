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

    async def test_pathsend(self):
        async with self.factory("pathsend_app.py")(port=0) as server:
            self.assertEqual(decode(await request(server.address, GET)),
                             (200, (EXAMPLES / "sample.txt").read_bytes()))

    async def test_duplex(self):
        from test_request_streaming import read_head
        from test_streaming import read_chunk
        async with self.factory("duplex_app.py")(port=0) as server:
            reader, writer = await asyncio.open_connection(*server.address)
            try:
                writer.write(b"POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 4\r\nConnection: close\r\n\r\n")
                await writer.drain()
                self.assertIn(b"200", await read_head(reader))
                self.assertEqual(await read_chunk(reader), b"ready\n")
                writer.write(b"echo")
                await writer.drain()
                self.assertEqual(await read_chunk(reader), b"echo")
                self.assertEqual(await read_chunk(reader), b"")
            finally:
                writer.close()
                await writer.wait_closed()

    async def test_limits(self):
        async with self.factory("limits_app.py")(port=0) as server:
            self.assertEqual(decode(await request(server.address, GET)),
                             (200, b"bounded listener\n"))
            oversized = (b"POST / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n"
                         b"Content-Length: 65537\r\n\r\n")
            self.assertEqual(decode(await request(server.address, oversized))[0], 413)
