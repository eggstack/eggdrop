import asyncio
from eggdrop import Server


async def app(scope, receive, send):
    trailers = "http.response.trailers" in scope["extensions"]
    headers = [(b"content-type", b"text/plain")]
    if trailers:
        headers.append((b"trailer", b"x-record-count"))
    await send({"type": "http.response.start", "status": 200,
                "headers": headers, "trailers": trailers})
    await send({"type": "http.response.body", "body": b"one\n"})
    if trailers:
        await send({"type": "http.response.trailers", "headers": [(b"x-record-count", b"1")]})


def create_server(port=8000):
    return Server(app, port=port, lifespan="off")


async def main():
    async with create_server() as server:
        print(f"Listening on {server.address}", flush=True)
        await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main())
