"""Only invoked against the locally built, disposable hybrid H1 wheel."""
import asyncio
import json
import os
import socket
import sys
import sysconfig
import unittest

from eggdrop import RSGIServer, Server, WSGIServer
from test_proxy import adapters, check_gil
from test_examples import decode

CLIENT = os.environ["EGGDROP_FIXTURE_CLIENT"]
IDENTITY = os.environ["EGGDROP_FIXTURE_IDENTITY"]


async def client(mode, address, path="/"):
    proc = await asyncio.create_subprocess_exec(
        CLIENT, mode, IDENTITY, str(address[1]), path,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
    try:
        out, err = await asyncio.wait_for(proc.communicate(), 20)
        if proc.returncode:
            raise AssertionError(err.decode(errors="replace"))
        return out
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()


class H1Rehearsal(unittest.IsolatedAsyncioTestCase):
    async def test_trusted_h1_and_websocket_application_mapping(self):
        self.assertTrue(sysconfig.get_config_var("Py_GIL_DISABLED"))
        self.assertFalse(sys._is_gil_enabled())
        for server in adapters(None):
            async with server:
                address = server.address
                for _ in range(2):
                    response = await client("http", address)
                    status, body = decode(response)
                    self.assertEqual(status, 200)
                    observed = json.loads(body)
                    self.assertEqual(observed["scheme"], "https")
                    self.assertEqual(observed["client"][0] if isinstance(observed["client"], list)
                                     else observed["client"].split(":")[0], "127.0.0.1")
                    self.assertIn("host", observed["headers"])
                for mode in ("wrong-name", "untrusted", "classical"):
                    await client(mode, address)
                if not isinstance(server, WSGIServer):
                    observed = json.loads(await client("ws", address))
                    self.assertEqual(observed["scheme"], "https" if isinstance(server, RSGIServer) else "wss")
            with socket.socket() as probe:
                probe.settimeout(2)
                self.assertNotEqual(probe.connect_ex(address), 0)
        self.assertFalse(sys._is_gil_enabled())

    async def test_held_application_drain(self):
        entered, release = asyncio.Event(), asyncio.Event()
        async def app(scope, receive, send):
            check_gil()
            self.assertEqual(scope["scheme"], "https")
            await receive()
            if scope["path"] == "/held":
                entered.set()
                await release.wait()
            await send({"type": "http.response.start", "status": 200,
                        "headers": [(b"content-length", b"2")]})
            await send({"type": "http.response.body", "body": b"ok"})

        server = Server(app, port=0, lifespan="off", graceful_shutdown_timeout=5)
        await server.start()
        address = server.address
        active = asyncio.create_task(client("http", address, "/held"))
        stopping = None
        try:
            await asyncio.wait_for(entered.wait(), 10)
            stopping = asyncio.create_task(server.shutdown())
            await asyncio.sleep(0.1)
            self.assertFalse(stopping.done())
            release.set()
            self.assertEqual(decode(await asyncio.wait_for(active, 10)), (200, b"ok"))
            await asyncio.wait_for(stopping, 10)
            with socket.socket() as probe:
                probe.settimeout(2)
                self.assertNotEqual(probe.connect_ex(address), 0)
        finally:
            release.set()
            if not active.done():
                active.cancel()
                await asyncio.gather(active, return_exceptions=True)
            if stopping is not None:
                await asyncio.gather(stopping, return_exceptions=True)
            else:
                await server.shutdown()


if __name__ == "__main__":
    unittest.main(verbosity=2)
