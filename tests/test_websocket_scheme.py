"""WebSocket scheme projection across cleartext and authenticated proxy paths."""
import json
import unittest

from eggdrop import RSGIServer
from test_proxy import POLICY, adapters, forwarded, with_headers
from test_websocket import HANDSHAKE, connect, frame, read_frame


class WebsocketSchemeTests(unittest.IsolatedAsyncioTestCase):
    async def observe(self, address, wire):
        reader, writer, head = await connect(address, wire)
        try:
            self.assertIn(b"101", head)
            opcode, data = await read_frame(reader)
            self.assertEqual(opcode, 1)
            writer.write(frame(8))
            await writer.drain()
            return json.loads(data)
        finally:
            writer.close()
            await writer.wait_closed()

    async def test_direct_transport_ignores_forwarded_scheme(self):
        for server in adapters(None)[:3]:
            with self.subTest(adapter=type(server).__name__):
                expected = "http" if isinstance(server, RSGIServer) else "ws"
                async with server:
                    for wire in (
                        HANDSHAKE,
                        with_headers(HANDSHAKE, *forwarded(),
                                     b"Forwarded: proto=https", b"X-Forwarded-Ssl: on"),
                    ):
                        seen = await self.observe(server.address, wire)
                        self.assertEqual(seen["scheme"], expected)
                        self.assertNotIn("x-eggdrop-proxy-token", seen["headers"])

    async def test_authenticated_http_and_https_projection(self):
        for server in adapters(POLICY)[:3]:
            with self.subTest(adapter=type(server).__name__):
                async with server:
                    for proto in (b"http", b"https"):
                        with self.subTest(proto=proto):
                            seen = await self.observe(
                                server.address, with_headers(HANDSHAKE, *forwarded(proto=proto)),
                            )
                            expected = (proto.decode() if isinstance(server, RSGIServer)
                                        else ("wss" if proto == b"https" else "ws"))
                            self.assertEqual(seen["scheme"], expected)
                            self.assertNotIn("x-eggdrop-proxy-token", seen["headers"])
                            self.assertNotIn("x-forwarded-proto", seen["headers"])

    async def test_proxy_scheme_without_valid_provenance_is_rejected(self):
        for server in adapters(POLICY)[:3]:
            with self.subTest(adapter=type(server).__name__):
                async with server:
                    variants = (
                        (with_headers(HANDSHAKE, b"X-Forwarded-Proto: https"), b"403"),
                        (with_headers(HANDSHAKE, *forwarded(token=b"ff" * 32)), b"403"),
                        (with_headers(HANDSHAKE, *forwarded(proto=b"wss")), b"400"),
                        (with_headers(HANDSHAKE, *forwarded(),
                                      b"X-Forwarded-Proto: http"), b"400"),
                    )
                    for wire, status in variants:
                        reader, writer, head = await connect(server.address, wire)
                        try:
                            self.assertIn(status, head)
                            self.assertNotIn(b"101", head)
                        finally:
                            writer.close()
                            await writer.wait_closed()
