"""Authenticated proxy policy through actual loopback HTTP and WebSocket traffic."""
import asyncio
import contextlib
import json
import sys
import sysconfig
import unittest
from contextlib import asynccontextmanager

from eggdrop import ProxyPolicy, RSGIServer, Server, ThreadedServer, WSGIServer
from test_examples import decode
from test_websocket import HANDSHAKE, connect, frame, read_frame
from test_wire import request

TOKEN = "12" * 32
GET = b"GET / HTTP/1.1\r\nHost: example.test\r\nConnection: close\r\n\r\n"
POLICY = ProxyPolicy("127.0.0.1", TOKEN)


def with_headers(wire, *lines):
    return wire.replace(b"\r\n\r\n", b"\r\n" + b"\r\n".join(lines) + b"\r\n\r\n", 1)


def forwarded(token=TOKEN.encode(), ip=b"2001:db8::1", proto=b"https", port=b"12345"):
    return (b"X-EggDrop-Proxy-Token: " + token, b"X-Forwarded-For: " + ip,
            b"X-Forwarded-Proto: " + proto, b"X-EggDrop-Client-Port: " + port)


def check_gil():
    if sysconfig.get_config_var("Py_GIL_DISABLED"):
        assert not sys._is_gil_enabled()


def record(scope):
    return {"scheme": scope["scheme"], "client": scope["client"],
            "server": scope["server"], "headers": [name.decode() for name, _ in scope["headers"]]}


async def asgi(scope, receive, send):
    check_gil()
    await receive()
    data = json.dumps(record(scope)).encode()
    if scope["type"] == "websocket":
        await send({"type": "websocket.accept"})
        await send({"type": "websocket.send", "text": data.decode()})
        await receive()
        return
    await send({"type": "http.response.start", "status": 200,
                "headers": [(b"content-length", str(len(data)).encode())]})
    await send({"type": "http.response.body", "body": data})


async def rsgi(scope, protocol):
    check_gil()
    names = [name for name in ("x-forwarded-for", "x-forwarded-proto",
                              "x-eggdrop-proxy-token", "forwarded", "x-real-ip",
                              "x_forwarded_host", "x-test", "host") if name in scope.headers]
    data = json.dumps({"scheme": scope.scheme, "client": scope.client,
                       "server": scope.server, "headers": names})
    if scope.proto == "ws":
        socket = await protocol.accept()
        await socket.send_str(data)
        try:
            await socket.receive()
        except RuntimeError:
            pass
        return
    protocol.response_str(200, [], data)


def wsgi(env, start):
    check_gil()
    data = json.dumps({"scheme": env["wsgi.url_scheme"],
                       "client": [env.get("REMOTE_ADDR"), env.get("REMOTE_PORT")],
                       "server": [env["SERVER_NAME"], env["SERVER_PORT"]],
                       "headers": [k[5:].lower().replace("_", "-") for k in env if k.startswith("HTTP_")]}).encode()
    start("200 OK", [("Content-Length", str(len(data)))])
    return [data]


def adapters(policy):
    common = {"host": "127.0.0.1", "port": 0, "proxy_policy": policy}
    return (Server(asgi, lifespan="off", **common),
            ThreadedServer(asgi, lifespan="off", **common),
            RSGIServer(rsgi, **common), WSGIServer(wsgi, **common))


@asynccontextmanager
async def proxy(backend):
    children = set()

    async def pump(reader, writer):
        while data := await reader.read(4096):
            writer.write(data)
            await writer.drain()

    async def bridge(reader, writer):
        upstream = None
        tasks = []
        try:
            head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 5)
            first, *headers = head[:-4].split(b"\r\n")
            clean = []
            for line in headers:
                name = line.split(b":", 1)[0].lower().replace(b"_", b"-")
                if (name.startswith((b"x-forwarded-", b"x-eggdrop-", b"x-original-"))
                        or name in (b"forwarded", b"x-real-ip")):
                    continue
                clean.append(line)
            ip, port = writer.get_extra_info("peername")
            upstream_reader, upstream = await asyncio.open_connection(*backend)
            upstream.write(b"\r\n".join([first, *clean,
                           *forwarded(ip=ip.encode(), port=str(port).encode())]) + b"\r\n\r\n")
            await upstream.drain()
            tasks = [asyncio.create_task(pump(reader, upstream)),
                     asyncio.create_task(pump(upstream_reader, writer))]
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in tasks:
                task.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            for socket in (upstream, writer):
                if socket is not None:
                    socket.close()
                    with contextlib.suppress(OSError):
                        await socket.wait_closed()

    def accept(reader, writer):
        task = asyncio.create_task(bridge(reader, writer))
        children.add(task)

    listener = await asyncio.start_server(accept, "127.0.0.1", 0)
    try:
        yield listener.sockets[0].getsockname()[:2]
    finally:
        listener.close()
        await listener.wait_closed()
        if children:
            await asyncio.wait_for(asyncio.gather(*children), 10)


async def proxied_http(address, wire):
    reader, writer = await asyncio.open_connection(*address)
    peer = writer.get_extra_info("sockname")
    try:
        writer.write(wire)
        await writer.drain()
        return peer, decode(await asyncio.wait_for(reader.read(), 5))
    finally:
        writer.close()
        await writer.wait_closed()


class ProxyTests(unittest.IsolatedAsyncioTestCase):
    async def test_real_proxy_replaces_client_claims_all_adapters(self):
        hostile = with_headers(GET, *forwarded(token=b"attacker", ip=b"198.51.100.1",
                                              proto=b"http", port=b"1"),
                               b"Forwarded: for=198.51.100.1", b"X-Real-IP: 198.51.100.1",
                               b"X_Forwarded_Host: attacker.test", b"X-Test: preserved")
        for server in adapters(POLICY):
            with self.subTest(adapter=type(server).__name__):
                async with server:
                    async with proxy(server.address) as address:
                        peer, (status, body) = await proxied_http(address, hostile)
                    self.assertEqual(status, 200)
                    observed = json.loads(body)
                    self.assertEqual(observed["scheme"], "https")
                    if isinstance(server, RSGIServer):
                        self.assertEqual(observed["client"], f"{peer[0]}:{peer[1]}")
                        self.assertEqual(observed["server"], f"{server.address[0]}:{server.address[1]}")
                    else:
                        self.assertEqual(observed["client"][0], peer[0])
                        self.assertEqual(int(observed["client"][1]), peer[1])
                        self.assertEqual(observed["server"][0], server.address[0])
                        self.assertEqual(int(observed["server"][1]), server.address[1])
                    self.assertIn("x-test", observed["headers"])
                    self.assertIn("host", observed["headers"])
                    self.assertFalse(any(name.startswith(("x-forwarded", "x-eggdrop"))
                                         or name in ("forwarded", "x-real-ip", "x_forwarded_host")
                                         for name in observed["headers"]))
                    self.assertNotIn(TOKEN.encode(), body)

    async def test_unauthenticated_direct_and_ambiguous_metadata_rejected_all_adapters(self):
        variants = [((b"X-Forwarded-For: 198.51.100.1", b"X-Forwarded-Proto: https"), 403),
                    (forwarded(token=b"ff" * 32), 403),
                    ((*forwarded(), b"X-EggDrop-Proxy-Token: " + TOKEN.encode()), 403),
                    ((*forwarded(), b"X-Forwarded-For: 198.51.100.1"), 400),
                    (forwarded(ip=b"192.0.2.1, 198.51.100.1"), 400),
                    (forwarded(ip=b"fe80::1%eth0"), 400),
                    (forwarded(proto=b"https, http"), 400),
                    (forwarded(port=b"65536"), 400),
                    (forwarded()[:-1], 400),
                    ((*forwarded(), b"X_Forwarded_For: 198.51.100.1"), 400)]
        for server in adapters(POLICY):
            with self.subTest(adapter=type(server).__name__):
                async with server:
                    for lines, status in variants:
                        wire = await request(server.address, with_headers(GET, *lines))
                        self.assertEqual(decode(wire)[0], status)
                        self.assertNotIn(TOKEN.encode(), wire)
                    status, body = decode(await request(server.address, with_headers(GET, *forwarded())))
                    self.assertEqual(status, 200)
                    seen = json.loads(body)
                    expected = "[2001:db8::1]:12345" if isinstance(server, RSGIServer) else "2001:db8::1"
                    actual = seen["client"] if isinstance(server, RSGIServer) else seen["client"][0]
                    self.assertEqual(actual, expected)
                    self.assertEqual(seen["scheme"], "https")

    async def test_default_preserves_transport_metadata_and_exact_proxy_peer_required(self):
        for server in adapters(None):
            async with server:
                status, body = decode(await request(server.address, with_headers(GET, *forwarded())))
                self.assertEqual(status, 200)
                seen = json.loads(body)
                self.assertEqual(seen["scheme"], "http")
                self.assertNotIn("x-eggdrop-proxy-token", seen["headers"])
                self.assertTrue((seen["client"] if isinstance(server, RSGIServer)
                                 else seen["client"][0]).startswith("127.0.0.1"))
        async with Server(asgi, lifespan="off", host="127.0.0.1", port=0,
                          proxy_policy=ProxyPolicy("::1", TOKEN)) as server:
            self.assertEqual(decode(await request(server.address, with_headers(GET, *forwarded())))[0], 403)

    async def test_websocket_scheme_and_rejection(self):
        for server in adapters(POLICY)[:3]:
            async with server:
                r, w, head = await connect(server.address, HANDSHAKE)
                try:
                    self.assertIn(b"403", head)
                finally:
                    w.close()
                    await w.wait_closed()
                async with proxy(server.address) as address:
                    r, w, head = await connect(address, with_headers(HANDSHAKE, *forwarded(proto=b"http")))
                    try:
                        self.assertIn(b"101", head)
                        opcode, data = await read_frame(r)
                        self.assertEqual(opcode, 1)
                        seen = json.loads(data)
                        self.assertEqual(seen["scheme"], "https" if isinstance(server, RSGIServer) else "wss")
                        self.assertNotIn("x-eggdrop-proxy-token", seen["headers"])
                        w.write(frame(8))
                        await w.drain()
                    finally:
                        w.close()
                        await w.wait_closed()
                r, w, head = await connect(server.address, with_headers(HANDSHAKE, *forwarded()))
                try:
                    self.assertIn(b"101", head)
                    opcode, data = await read_frame(r)
                    self.assertEqual(opcode, 1)
                    seen = json.loads(data)
                    self.assertEqual(seen["scheme"], "https" if isinstance(server, RSGIServer) else "wss")
                    self.assertNotIn("x-eggdrop-proxy-token", seen["headers"])
                    w.write(frame(8))
                    await w.drain()
                finally:
                    w.close()
                    await w.wait_closed()

    def test_policy_invalid_configuration_and_redacted_repr(self):
        self.assertNotIn(TOKEN, repr(POLICY))
        for peer, token in (("0.0.0.0", TOKEN), ("localhost", TOKEN), ("::1%2", TOKEN),
                            ("127.0.0.1", ""), ("127.0.0.1", "A"*64)):
            with self.assertRaises(ValueError):
                ProxyPolicy(peer, token)
        with self.assertRaises(ValueError):
            Server(asgi, proxy_policy={"peer": "127.0.0.1"})
