import asyncio
from contextlib import asynccontextmanager, suppress
from importlib.metadata import version
import json
import os
import socket
import struct
import sys
import sysconfig
import unittest

from eggdrop import RSGIServer
from eggdrop.rsgi import ProtocolClosed, ProtocolError
from test_websocket import HANDSHAKE, connect, frame, read_frame


async def portable(scope, protocol):
    if scope.proto == "http":
        protocol.write_str(200, [], "ready")
        return
    if scope.path == "/deny":
        protocol.close(401)
        return
    if scope.path == "/implicit":
        return
    reader, writer = await protocol.accept()
    await writer.write_str(json.dumps([scope.proto, scope.rsgi_version, scope.scheme, scope.http_version]))
    for _ in range(2):
        msg = await reader.read()
        if msg.kind == 1:
            await writer.write_bytes(msg.data)
        else:
            await writer.write_str(msg.data)
    writer.close(4001)
    try:
        await writer.write_str("wrong")
    except Exception:
        pass
    else:
        raise AssertionError("write after close succeeded")
    # The writer's terminal state must not preclude independent reader progress.
    msg = await reader.read()
    assert msg.kind == 2 and msg.data == "last"

async def exercise(address):
    out = []
    for path in (b"/deny", b"/implicit"):
        r, w, head = await connect(address, HANDSHAKE.replace(b"/socket", path))
        out.append(int(head.split()[1]))
        w.close()
        await w.wait_closed()
    r, w, head = await connect(address)
    try:
        assert int(head.split()[1]) == 101
        out.append(json.loads((await read_frame(r))[1]))
        w.write(frame(1, b"hel", fin=False) + frame(0, b"lo") + frame(2, b"\x00\xff"))
        await w.drain()
        out.extend([await read_frame(r), await read_frame(r)])
        w.write(frame(1, b"last"))
        await w.drain()
        out.append(await read_frame(r))
        w.write(frame(8, struct.pack("!H", 4001)))
        await w.drain()
    finally:
        w.close()
        await w.wait_closed()
    return out

@asynccontextmanager
async def reference():
    from granian.server.embed.asyncio import Server
    from granian.constants import Interfaces, HTTPModes
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        port = reservation.getsockname()[1]
    server = Server(portable, address="127.0.0.1", port=port, interface=Interfaces.RSGI,
                    http=HTTPModes.http1, websockets=True, log_enabled=False)
    task = asyncio.create_task(server.serve())
    try:
        async with asyncio.timeout(10):
            while True:
                if task.done():
                    await task
                    raise RuntimeError("reference exited")
                try:
                    r, w = await asyncio.open_connection("127.0.0.1", port)
                except OSError:
                    await asyncio.sleep(.05)
                else:
                    w.close()
                    await w.wait_closed()
                    break
        yield "127.0.0.1", port
    finally:
        if not task.done():
            server.stop()
        await asyncio.wait_for(task, 15)


class CandidateTests(unittest.IsolatedAsyncioTestCase):
    async def test_wire(self):
        async with RSGIServer(portable, port=0, rsgi_version="2.0") as s:
            observed = await exercise(s.address)
        self.assertEqual(observed, [401, 403, ["ws", "2.0", "http", "1.1"],
                                   (1, b"hello"), (2, b"\x00\xff"), (8, struct.pack("!H", 4001))])

    async def test_overlap_and_cancelled_read(self):
        async def app(scope, protocol):
            reader, writer = await protocol.accept()
            with self.assertRaises(ProtocolError):
                await protocol.accept()
            for code in (True, 999, 1005, 1006, 1015, 2999, 5000, "1000"):
                with self.assertRaises(ProtocolError):
                    writer.close(code)
            pending = asyncio.create_task(reader.read())
            await asyncio.sleep(0)
            with self.assertRaises(ProtocolError):
                await reader.read()
            pending.cancel()
            with suppress(asyncio.CancelledError):
                await pending
            await writer.write_str("ready")
            await writer.write_str((await reader.read()).data)
            writer.close()
            writer.close(4001)
            with self.assertRaises(ProtocolClosed):
                await writer.write_bytes(b"wrong")
        async with RSGIServer(app, port=0, rsgi_version="2.0") as s:
            r,w,head = await connect(s.address)
            try:
                self.assertIn(b"101", head)
                self.assertEqual(await read_frame(r), (1,b"ready"))
                w.write(frame(1,b"retained"))
                await w.drain()
                self.assertEqual(await read_frame(r),(1,b"retained"))
                self.assertEqual(await read_frame(r),(8,struct.pack("!H",1000)))
                w.write(frame(8))
                await w.drain()
            finally:
                w.close()
                await w.wait_closed()

    async def test_failure_and_protocol_closure(self):
        async def app(scope, protocol):
            if scope.path == "/pre":
                raise ValueError("PRIVATE_ERROR")
            reader, writer = await protocol.accept()
            if scope.path == "/post":
                writer.close(4001)
                raise ValueError("PRIVATE_ERROR")
            if scope.path == "/explicit":
                writer.close(4002)
                protocol.close(401)
                protocol.close(402)
            elif scope.path == "/default":
                protocol.close(401)
            elif scope.path == "/limits":
                with self.assertRaises(ProtocolError):
                    await writer.write_bytes(b"x" * (1024 * 1024 + 1))
                with self.assertRaises(ProtocolError):
                    await writer.write_str("é" * (1024 * 1024 // 2 + 1))
                await writer.write_str("bounded")
                writer.close(4003)
        async with RSGIServer(app, port=0, rsgi_version="2.0") as s:
            r,w,head = await connect(s.address, HANDSHAKE.replace(b"/socket",b"/pre"))
            try:
                self.assertIn(b"500",head)
                self.assertNotIn(b"PRIVATE_ERROR",head)
            finally:
                w.close()
                await w.wait_closed()
            for path, payload in ((b"/post",struct.pack("!H",1011)),
                                  (b"/explicit",struct.pack("!H",4002)),
                                  (b"/default",b""),
                                  (b"/limits",struct.pack("!H",4003))):
                r,w,head = await connect(s.address,HANDSHAKE.replace(b"/socket",path))
                try:
                    self.assertIn(b"101",head)
                    if path == b"/limits":
                        self.assertEqual(await read_frame(r),(1,b"bounded"))
                    self.assertEqual(await read_frame(r),(8,payload))
                    w.write(frame(8))
                    await w.drain()
                finally:
                    w.close()
                    await w.wait_closed()

@unittest.skipUnless(os.environ.get("EGGDROP_RSGI2_REFERENCE") == "1",
                     "run the Granian 3 reference in its separate environment")
class ReferenceTests(unittest.IsolatedAsyncioTestCase):
    async def test_reference(self):
        self.assertEqual(version("granian"),"3.0.0")
        async with reference() as address:
            expected=await exercise(address)
        async with RSGIServer(portable,port=0,rsgi_version="2.0") as s:
            actual=await exercise(s.address)
        self.assertEqual(actual,expected)
        if sysconfig.get_config_var("Py_GIL_DISABLED"):
            self.assertFalse(sys._is_gil_enabled())
