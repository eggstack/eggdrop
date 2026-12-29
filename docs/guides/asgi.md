# ASGI applications

Use `eggdrop.Server` for a single application event loop, or `eggdrop.ThreadedServer` for independent serving loops on Python threads. Both use one EggServe HTTP/1.1 listener.

## Basic ASGI

```python
import asyncio
from eggdrop import Server

async def app(scope, receive, send):
    await send({"type": "http.response.start", "status": 200,
                "headers": [(b"content-type", b"text/plain")]})
    await send({"type": "http.response.body", "body": b"Hello\n"})

async def main():
    async with Server(app, lifespan="off") as server:
        print(server.address)
        await asyncio.Event().wait()

asyncio.run(main())
```

A server is single-use. The async context manager starts it, waits for readiness and shuts it down on exit. Use `port=0` for an OS-assigned port and read `server.address` after startup. Explicit `await server.start()` and `await server.shutdown()` are also supported on the owning control loop.

Runnable examples: [plain ASGI](../../examples/hello.py), [FastAPI](../../examples/fastapi_app.py).

## Lifespan and state

The server sends ASGI lifespan 2.0 startup before binding. It copies lifespan state shallowly into each request scope. Use `lifespan="on"` to require a successful startup; `"auto"` (default) allows applications which do not implement lifespan, and `"off"` disables it. Failed startup and timeout prevent listening. Shutdown drains HTTP work before lifespan cleanup; `lifespan_timeout` bounds the lifecycle phases separately.

## Multiple serving loops

```python
import asyncio
from eggdrop import ThreadedServer
from fastapi import FastAPI

def create_app():
    app = FastAPI()

    @app.get("/")
    async def hello():
        return {"hello": "world"}

    return app

async def main():
    async with ThreadedServer(create_app, app_factory=True, workers=2,
                              max_tasks=16, port=8000):
        await asyncio.Event().wait()

asyncio.run(main())
```

The synchronous zero-argument factory executes once on each worker's loop. If `app_factory=False`, the same application object is shared across workers and must be thread-safe. Every worker runs its own lifespan. The global `max_tasks` limits app work across all loops, not per worker. See [threaded FastAPI example](../../examples/threaded_fastapi.py).

## Streaming

Receive request events until `more_body` is false. Each demand reads at most 64 KiB; the server does not prefetch the upload. A failed upload does not produce successful EOF. Send a response start, followed by one or more response body events. Set `more_body=True` for intermediate events; send a final event with `more_body=False` to end the response.

Backpressure is asynchronous: await each `send`. A final body can complete the response while background application cleanup still owns an admission slot. A committed stream that fails closes rather than sending another status.

Full-duplex upload/download is not supported: committing an early response abandons unread upload data. Response trailers, WebSockets and public deployment are not supported. See [limits](../reference/limits.md) for further details.

[Examples](../../examples/) · [Configuration](../reference/configuration.md)
