"""Reserve a local port before starting the ASGI app."""
import asyncio

from eggdrop import PreboundListener, Server


async def app(scope, receive, send):
    await receive()
    await send({"type": "http.response.start", "status": 200})
    await send({"type": "http.response.body", "body": b"prebound listener\n"})


async def main():
    listener = PreboundListener()
    try:
        print(f"Reserved {listener.address[0]}:{listener.address[1]}")
        async with Server(app, lifespan="off", listener=listener) as server:
            print(f"Listening on {server.address[0]}:{server.address[1]}")
            await asyncio.Event().wait()
    finally:
        listener.close()


if __name__ == "__main__":
    asyncio.run(main())
