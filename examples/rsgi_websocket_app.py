"""A local RSGI HTTP and WebSocket echo application."""
import asyncio

from eggdrop import RSGIServer


async def app(scope, protocol):
    if scope.proto == "http":
        protocol.response_str(200, [("content-type", "text/plain")], "Connect a WebSocket to /socket")
        return
    if scope.path != "/socket":
        protocol.close(404)
        return
    transport = await protocol.accept()
    while True:
        msg = await transport.receive()
        if msg.kind == 0:
            return
        if msg.kind == 1:
            await transport.send_bytes(msg.data)
        elif msg.kind == 2:
            await transport.send_str(msg.data)


def create_server(*, port=8000):
    return RSGIServer(app, port=port)


async def main():
    async with create_server() as server:
        print(f"Serving ws://{server.address[0]}:{server.address[1]}/socket")
        await asyncio.Event().wait()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
