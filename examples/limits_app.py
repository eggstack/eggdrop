"""Local ASGI example with conservative listener budgets."""
import asyncio

from eggdrop import Limits, Server


async def app(scope, receive, send):
    await receive()
    await send({"type": "http.response.start", "status": 200,
                "headers": [(b"content-type", b"text/plain")]})
    await send({"type": "http.response.body", "body": b"bounded listener\n"})


def create_server(port=8000):
    limits = Limits(max_connections=16, max_request_body_bytes=64 * 1024,
                    max_buffered_response_bytes=64 * 1024,
                    max_websocket_message_bytes=64 * 1024,
                    handler_timeout=5.0, response_write_timeout=5.0)
    return Server(app, port=port, max_tasks=4, lifespan="off", limits=limits)


async def main():
    async with create_server() as server:
        print(f"Listening on {server.address[0]}:{server.address[1]}")
        await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main())
