import asyncio
from pathlib import Path

from eggdrop import Server

FILE = Path(__file__).with_name("sample.txt").resolve()


async def app(scope, receive, send):
    await send({"type": "http.response.start", "status": 200,
                "headers": [(b"content-type", b"text/plain")]})
    await send({"type": "http.response.pathsend", "path": str(FILE)})


def create_server(port=8000):
    return Server(app, lifespan="off", port=port)


async def main():
    async with create_server() as server:
        print(f"Listening on {server.address}", flush=True)
        await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main())
