import asyncio
from pathlib import Path
from eggdrop import RSGIServer


async def app(scope, protocol):
    if scope.path == "/echo":
        body = await protocol()
        protocol.response_bytes(200, [("content-type", "application/octet-stream")], body)
    elif scope.path == "/file":
        protocol.response_file(200, [("content-type", "text/plain")],
                               str(Path(__file__).with_name("sample.txt")))
    elif scope.path == "/stream":
        stream = protocol.response_stream(200, [("content-type", "text/plain")])
        await stream.send_str("hello ")
        await stream.send_bytes(b"from EggDrop\n")
    else:
        protocol.response_str(200, [("content-type", "text/plain")], "hello from RSGI\n")


def create_server(port=8000):
    return RSGIServer(app, port=port, workers=2)


async def main():
    async with create_server() as server:
        print(f"Listening on {server.address}", flush=True)
        await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main())
