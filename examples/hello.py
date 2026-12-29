import asyncio
from eggdrop import Server

async def app(scope, receive, send):
    request = await receive()
    assert request["type"] == "http.request"
    await send({"type": "http.response.start", "status": 200,
                "headers": [(b"content-type", b"text/plain")]})
    await send({"type": "http.response.body", "body": b"hello from EggServe\n"})

async def main():
    async with Server(app) as server:
        print(f"Listening on {server.address}", flush=True)
        await asyncio.Event().wait()

if __name__ == "__main__":
    asyncio.run(main())
