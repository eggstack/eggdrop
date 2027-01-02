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

The server sends ASGI lifespan 2.0 startup before binding. It copies lifespan state shallowly into each request scope. Use `lifespan="on"` to require a successful startup; `"auto"` (default) allows applications which do not implement lifespan, and `"off"` disables it. Failed startup and timeout prevent listening. Shutdown drains HTTP and WebSocket work before lifespan cleanup; `lifespan_timeout` bounds the lifecycle phases separately.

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

If a serving event loop stops unexpectedly, the shared listener stops admitting work and the server attempts to drain all workers and their lifespans. `shutdown()` reports the worker failure; the foreground CLI exits unsuccessfully after cooperative cleanup. Python threads cannot safely be killed: use an external process supervisor with a stop deadline for non-cooperative application work.

## Streaming

Receive request events until `more_body` is false. Each demand reads at most 64 KiB; the server does not prefetch the upload. A failed upload does not produce successful EOF. Send a response start, followed by one or more response body events. Set `more_body=True` for intermediate events; send a final event with `more_body=False` to end the response.

Backpressure is asynchronous: await each `send`. A final body can complete the response while background application cleanup still owns an admission slot. A committed stream that fails closes rather than sending another status.

ASGI streaming permits continued upload reads after the response starts. For example, an application can send an initial response chunk while a client is still uploading, then await additional request events. A pending receive remains active across response commitment. The upload is still demand-driven and subject to the cumulative body limit and EggServe's body deadline. A final response abandons any remaining upload; the connection may close rather than be reused. A failed upload after commitment closes an incomplete response instead of sending a second status.

Run [the duplex echo example](../../examples/duplex_app.py) with `python examples/duplex_app.py`. It sends a readiness marker before receiving the upload, then echoes the bytes as they arrive. Use a client that can read a streaming response while sending its request (some HTTP clients buffer one direction). Buffered final responses and the WSGI/RSGI adapters do not provide this behavior. Public deployment is not supported. See [limits](../reference/limits.md) for further details.

## File responses

HTTP scopes advertise the [ASGI path-send extension](https://asgi.readthedocs.io/en/latest/extensions.html#path-send),
`http.response.pathsend`. Send response start with the appropriate headers,
then one path-send event with an absolute, application-selected file path.
It replaces body events; do not mix the two or send a second path.

```python
from pathlib import Path

# Select a fixed file owned by the application.
file = Path(__file__).with_name("sample.txt").resolve()

async def app(scope, receive, send):
    await send({"type": "http.response.start", "status": 200,
                "headers": [(b"content-type", b"text/plain")]})
    await send({"type": "http.response.pathsend", "path": str(file)})
```

Run [the file example](../../examples/pathsend_app.py) with
`python examples/pathsend_app.py`. Starlette's ordinary `FileResponse`
can use this extension. EggDrop opens a regular file and passes its descriptor
to the native response transport, without buffering the file in Python.
This does not advertise zero-copy. A supplied content length must match
the opened file; HEAD carries the representation length without the body.
Use stable regular files chosen by trusted application code, never a
path constructed directly from request input. This is not a filesystem
sandbox or path traversal prevention mechanism. A missing or invalid file
with no completed response gives a sanitized server error. Interrupted
file-open work retains the app admission slot until that work finishes.

## Response trailers

For a body-bearing HTTP/1.1 response to a client that requested
`TE: trailers`, the scope advertises `http.response.trailers`. Declare
the field names in `Trailer` and set `trailers=True` on response start.
For example:

```python
await send({"type": "http.response.start", "status": 200, "trailers": True,
            "headers": [(b"trailer", b"x-record-count")]})
await send({"type": "http.response.body", "body": b"data"})
await send({"type": "http.response.trailers", "headers": [(b"x-record-count", b"1")]})
```

Run [the trailer example](../../examples/trailers_app.py) with
`python examples/trailers_app.py`, then inspect the complete wire response
with `curl --http1.1 --raw -i -H 'TE: trailers' http://127.0.0.1:8000/`.

Use `more_trailers=True` to send additional fields before the final trailer
message. Each field must have been declared; aggregate limits are 32 fields
and 8 KiB. EggServe owns chunked wire framing and validates any declared body
length. Incomplete, invalid or timed-out terminal data closes the connection
without a successful terminating chunk. HEAD, HTTP/1.0 and clients without
trailer negotiation do not receive the extension. Body-forbidden statuses and
`http.response.pathsend` cannot be combined with trailers.

## WebSockets

ASGI WebSocket 2.5 events are supported on the same HTTP/1.1 loopback
listener, using EggServe's native upgrade capability and the maintained
Rust Tungstenite codec. The server validates the key and version; the
application receives `websocket.connect`, then accepts an offered subprotocol
or closes before acceptance (HTTP 403). After acceptance, text and binary
messages, fragmentation, ping/pong and close frames are handled by the
codec. `websocket.disconnect` reports the received close code and reason
(or 1006 for a lost connection). A send after disconnect raises OSError.

```sh
python examples/websocket_app.py
```

Connect to `ws://127.0.0.1:8000/socket`. The runnable example echoes text
and binary messages; connect to `/denied` for a custom HTTP denial. Ordinary HTTP requests still work on the same port.
Both Server and ThreadedServer support ASGI WebSockets. RSGIServer supports
RSGI 1.6 WebSockets and the opt-in RSGI 2.0 WebSocket preview; WSGI remains HTTP-only. The application must enforce its own Origin and authentication
policy. Compression, TLS and public service are not supported.

Before accepting, an ASGI application can instead send
`websocket.http.response.start` followed by one or more
`websocket.http.response.body` messages when the scope advertises
`websocket.http.response`. For example, after receiving `websocket.connect`:

```python
await send({"type": "websocket.http.response.start", "status": 403,
            "headers": [(b"content-type", b"text/plain")]})
await send({"type": "websocket.http.response.body", "body": b"Access denied"})
```

This sends a normal HTTP denial and closes the HTTP/1.1 connection without
upgrading it. Stream bodies use the normal response bounds and backpressure;
trailers and application-selected connection framing are not supported.
Do not send WebSocket accept, close or frame messages after selecting a denial.

By default messages and frames are limited to 1 MiB each, handshake headers to
32 fields / 8 KiB including server-generated fields. Sends await bounded
native write completion; receive and send can progress independently.
Use `Limits(max_websocket_message_bytes=..., response_write_timeout=...)`
to change the message/frame and application-write bounds within supported ranges.
A slow peer or application applies backpressure. An idle peer disconnect
wakes the application; if one unconsumed message is buffered, later wire
events wait for demand or transport closure. Cancellation-resistant cleanup retains its admission
slot. See [limits](../reference/limits.md).

[Examples](../../examples/) · [Configuration](../reference/configuration.md)
