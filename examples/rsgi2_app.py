"""Run: eggdrop --interface rsgi --rsgi-version 2.0 rsgi2_app:app"""
from eggdrop import RSGIServer


async def app(scope, protocol):
    if scope.proto == "ws":
        if scope.path != "/socket":
            protocol.close(404)
            return
        reader, writer = await protocol.accept()
        while True:
            message = await reader.read()
            if message.kind == 0:
                return
            if message.kind == 1:
                await writer.write_bytes(message.data)
            elif message.kind == 2:
                await writer.write_str(message.data)
    elif scope.path == "/echo":
        protocol.write_bytes(200, [("content-type", "application/octet-stream")],
                             await protocol.read())
    elif scope.path == "/stream":
        writer = protocol.writer(200, [("content-type", "text/plain")])
        await writer.write_str("Hello ")
        await writer.write_bytes(b"from EggDrop\n")
    else:
        protocol.write_str(200, [("content-type", "text/plain")], "RSGI 2.0 HTTP and WebSocket preview\n")


def create_server(*, port=8000):
    return RSGIServer(app, port=port, rsgi_version="2.0")
