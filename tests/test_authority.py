"""HTTP/1 regression for the shared application header bridge."""
import json
import unittest

from eggdrop import RSGIServer, Server, ThreadedServer, WSGIServer
from test_examples import decode
from test_wire import request


def encode(host, forwarded):
    return json.dumps([host, forwarded]).encode()


async def asgi(scope, receive, send):
    await receive()
    headers = dict(scope["headers"])
    body = encode(headers[b"host"].decode(), headers[b"x-forwarded-host"].decode())
    await send({"type": "http.response.start", "status": 200,
                "headers": [(b"content-length", str(len(body)).encode())]})
    await send({"type": "http.response.body", "body": body})


async def rsgi(scope, protocol):
    await protocol()
    protocol.response_bytes(200, [], encode(scope.headers["host"], scope.headers["x-forwarded-host"]))


def wsgi(environ, start):
    body = encode(environ["HTTP_HOST"], environ["HTTP_X_FORWARDED_HOST"])
    start("200 OK", [("Content-Length", str(len(body)))])
    return [body]


class AuthorityTest(unittest.IsolatedAsyncioTestCase):
    async def test_http1_host_unchanged_across_adapters(self):
        wire = (b"GET / HTTP/1.1\r\nHost: Original.Test:8443\r\n"
                b"X-Forwarded-Host: untrusted.test\r\nConnection: close\r\n\r\n")
        for server in (Server(asgi, lifespan="off", port=0),
                       ThreadedServer(asgi, lifespan="off", port=0),
                       RSGIServer(rsgi, port=0), WSGIServer(wsgi, port=0)):
            with self.subTest(adapter=type(server).__name__):
                async with server:
                    status, body = decode(await request(server.address, wire))
                    self.assertEqual(status, 200)
                    self.assertEqual(json.loads(body), ["Original.Test:8443", "untrusted.test"])
