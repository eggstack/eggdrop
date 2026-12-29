"""Local ASGI example with conservative listener budgets."""
import asyncio

from eggdrop import Limits, Server


async def app(scope, receive, send):
    await receive()
    await send({"type": "http.response.start", "status": 200,
                "headers": [(b"content-type", b"text/plain")]})
    await send({"type": "http.response.body", "body": b"bounded listener\n"})


async def main():
    limits = Limits(max_connections=16, max_request_body_bytes=64 * 1024,
                    max_buffered_response_bytes=64 * 1024,
                    max_websocket_message_bytes=64 * 1024,
                    handler_timeout=5.0, response_write_timeout=5.0)
    async with Server(app, max_tasks=4, lifespan="off", limits=limits) as server:
        print(f"Listening on {server.address[0]}:{server.address[1]}")
        await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main())
