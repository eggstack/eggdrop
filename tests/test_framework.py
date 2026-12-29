"""Optional FastAPI and Starlette installed-framework witness."""
import importlib.util
import json
import sys
import sysconfig
import unittest

from eggdrop import Server
from test_wire import request

@unittest.skipUnless(importlib.util.find_spec("fastapi"), "install requirements-framework.txt")
class FrameworkTest(unittest.IsolatedAsyncioTestCase):
    async def test_fastapi_json_and_validation(self):
        from fastapi import FastAPI
        from pydantic import BaseModel

        class Input(BaseModel):
            name: str

        app = FastAPI()

        @app.post("/hello/{number}")
        async def hello(number: int, payload: Input):
            return {"number": number, "name": payload.name}

        async with Server(app, port=0) as server:
            body = b'{"name":"eggs"}'
            headers = (b"Content-Type: application/json\r\nContent-Length: " +
                       str(len(body)).encode() + b"\r\nConnection: close\r\n\r\n")
            valid = await request(server.address,
                                  b"POST /hello/7 HTTP/1.1\r\nHost: localhost\r\n" + headers + body)
            invalid = await request(server.address,
                                    b"POST /hello/nope HTTP/1.1\r\nHost: localhost\r\n" + headers + body)
        self.assertIn(b"200", valid.split(b"\r\n", 1)[0])
        self.assertEqual(json.loads(valid.split(b"\r\n\r\n", 1)[1]), {"number": 7, "name": "eggs"})
        self.assertIn(b"422", invalid.split(b"\r\n", 1)[0])
        if sysconfig.get_config_var("Py_GIL_DISABLED"):
            self.assertFalse(sys._is_gil_enabled(), "framework import re-enabled GIL")

    async def test_starlette_streaming_response(self):
        import asyncio
        from starlette.responses import StreamingResponse
        from test_streaming import GET, read_chunk

        release = asyncio.Event()
        async def generate():
            yield b"first"
            await release.wait()
            yield b"second"

        async def app(scope, receive, send):
            response = StreamingResponse(generate(), media_type="text/plain")
            await response(scope, receive, send)

        async with Server(app, lifespan="off", port=0) as server:
            reader, writer = await asyncio.open_connection(*server.address)
            try:
                writer.write(GET)
                await writer.drain()
                head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 3)
                self.assertIn(b"200", head)
                self.assertEqual(await read_chunk(reader), b"first")
                release.set()
                self.assertEqual(await read_chunk(reader), b"second")
                self.assertEqual(await read_chunk(reader), b"")
            finally:
                release.set()
                writer.close()
                await writer.wait_closed()
