# RSGI applications

`eggdrop.RSGIServer` implements a bounded HTTP/1.1 and WebSocket subset of [RSGI 1.6](https://github.com/emmett-framework/granian/blob/1dea08ec6331c17fbbc6ef6c4a4b92847878fc98/docs/spec/RSGI.md), the interface used by the pinned Granian 2.8.10 reference. The separate opt-in RSGI 2.0 HTTP and WebSocket preview is described below; 1.6 remains the default.

A coroutine accepts a typed scope and protocol. Unlike ASGI, response methods are synchronous, while body reads and stream sends are awaitable.

```python
import asyncio
from eggdrop import RSGIServer

async def app(scope, protocol):
    if scope.path == "/echo":
        body = await protocol()
        protocol.response_bytes(200, [("content-type", "application/octet-stream")], body)
    else:
        protocol.response_str(200, [("content-type", "text/plain")], "Hello\n")

async def main():
    async with RSGIServer(app, workers=2, port=8000):
        await asyncio.Event().wait()

asyncio.run(main())
```

See the [runnable RSGI example](../../examples/rsgi_app.py) for GET, POST echo, and response streaming.

## Protocol methods

| Operation | Method |
|---|---|
| Read the complete bounded request body | `await protocol()` |
| Read incremental request chunks | `async for chunk in protocol: ...` |
| Observe disconnect before response completion | `await protocol.client_disconnect()` |
| Empty or buffered response | `protocol.response_empty(status, headers)`, `response_bytes`, `response_str` |
| Stream response | `stream = protocol.response_stream(status, headers)`; await `stream.send_bytes(data)` or `stream.send_str(text)` |
| File response | `protocol.response_file(status, headers, path)` or `response_file_range(status, headers, path, start, end)` |

A request body is single-consumption. A second response does not replace a committed response. Response streaming uses the native bounded queue and awaitable backpressure. Failed committed streams close without a second status. Request and response length limits remain in force.

The scope exposes lower-case string headers, including `get_all(name)` for duplicates, method, scheme, decoded path, raw query string, protocol/version and endpoint addresses. Like the reference, the string header mapping omits opaque non-ASCII values from `items` and `get_all`; applications that require raw header bytes should use ASGI. The supported HTTP scope is origin-form HTTP/1.1. Full-duplex HTTP upload/download is not supported. Read the upload before opening its response stream. A complete response can finish before application cleanup; a disconnect watcher should be canceled once a response is sent.

## File responses

Pass a trusted, application-selected regular file path. The server opens and
checks the file on a blocking I/O lane and hands its owned handle to
EggServe's bounded file streaming runtime without buffering the whole file.
Range start is inclusive; end is exclusive. Provide appropriate headers, such
as Content-Type and Content-Range for 206 responses. An explicitly supplied
Content-Length must match the resolved file length or range. HEAD preserves
the representation length without reading the body.

Do not use an unvalidated request path as a filesystem path. Missing files
receive 404; invalid ranges and file errors fail closed (invalid numeric
range arguments raise ValueError before response commitment). The response
may finish before application cleanup, but ownership remains until file-open
work and the application have exited. A blocked filesystem operation cannot
be forcibly canceled inside the process.

## WebSocket applications

A WebSocket request uses the same application callable with `scope.proto == "ws"`,
`scope.method == "GET"`, and `scope.scheme == "http"` on the current cleartext listener.
With an authenticated [reverse proxy](reverse-proxy.md) reporting HTTPS, `scope.scheme`
is `"https"` while `scope.proto` remains `"ws"`. This is metadata from the trusted proxy,
not native TLS termination by EggDrop.
Its protocol object has different methods from HTTP:

```python
async def app(scope, protocol):
    if scope.proto == "http":
        protocol.response_str(200, [], "Connect a WebSocket")
        return
    if scope.path != "/socket":
        protocol.close(404)
        return
    transport = await protocol.accept()
    while True:
        message = await transport.receive()
        if message.kind == 0:
            return
        if message.kind == 1:
            await transport.send_bytes(message.data)
        elif message.kind == 2:
            await transport.send_str(message.data)
```

Run [the WebSocket echo example](../../examples/rsgi_websocket_app.py) with
`python examples/rsgi_websocket_app.py` and connect to
`ws://127.0.0.1:8000/socket`. Before acceptance, synchronous `protocol.close(status)`
rejects the upgrade with an empty HTTP response (default 403; final status 200–599).
After acceptance it closes the WebSocket without interpreting the HTTP status as a
WebSocket close code. Returning without accepting denies the upgrade; returning
after accepting closes it. The stable RSGI 1.6 `accept()` has no subprotocol or
response-header parameters, so no subprotocol is selected; use ASGI if required.
The application remains responsible for authentication and Origin policy.

The transport permits one pending receive and one pending send concurrently, and
shares the same native admission, frame/message limits and bounded streaming queues
as ASGI WebSockets. Incoming client close frames produce a message of kind 0 with
`data=None`; later receives and abrupt disconnects raise `eggdrop.rsgi.ProtocolClosed`.
Kind 1 is bytes, kind 2 is a string. Concurrent same-direction operations raise
`ProtocolError`. A canceled pending receive retains its demand for the next receive.
No extensions or custom close codes are exposed by this interface. Uncooperative
cleanup retains the application slot; shutdown does not force-kill Python threads.

## Worker loops and lifecycle

Each worker has its own Python loop and shares the native listener/admission limit. Set `app_factory=True` for a synchronous factory returning an independent app per worker; otherwise the same object is shared and must be thread-safe.

Application objects may expose `__rsgi__` in preference to their default callable, and synchronous `__rsgi_init__(loop)` and `__rsgi_del__(loop)` hooks. Each hook receives its worker's stopped loop, so it can call `loop.run_until_complete(...)`. All initialization must succeed before the listener binds. HTTP application and WebSocket work drain before cleanup. Remaining worker tasks are canceled and drained before the stopped-loop del hook; the hook can use the loop to complete cleanup. Uncooperative Python threads cannot be force-stopped.

Free-threaded CPython plus compatible dependencies support CPU parallelism across workers. Use the [installation guide](../installation.md) and [configuration reference](../reference/configuration.md).

[Limits](../reference/limits.md)

## RSGI 2.0 HTTP and WebSocket preview

Select `RSGIServer(app, rsgi_version="2.0")`, or run the [example](../../examples/rsgi2_app.py) from the examples directory:

```sh
eggdrop --interface rsgi --rsgi-version 2.0 rsgi2_app:app
```

The equivalent TOML setting is `[server]` with `interface = "rsgi"` and `rsgi_version = "2.0"`. This preview follows the asyncio binding in [RSGI 2.0](https://github.com/emmett-framework/granian/blob/d302e8a135171a688036aebc3feb1ca288e2d5f7/docs/spec/RSGI.md), not the older calling convention.

- `await protocol.read()` reads the bounded whole body; `protocol.reader()` returns a reader whose `await reader.read()` yields `(bytes, eof)` and which supports async iteration. Body consumption is exclusive.
- `await protocol.watch()` observes disconnect while the request is active; cancel a separate watcher when the response is sent.
- `write`, `write_str`, `write_bytes`, `write_file`, and `write_file_range` commit synchronously through the same response validation and trusted-file policy as 1.6. `writer` starts a bounded response stream with awaitable `write_bytes` and `write_str`.
- Optional `__rsgi_init__()` and `__rsgi_del__()` are synchronous no-argument hooks on their existing worker owner. Scope reports `rsgi_version == "2.0"`.
- HTTP `writer.abort()` requests an incomplete transport termination rather than a successful stream ending, where the response framing permits it.
- Before a WebSocket upgrade, `protocol.close(status)` denies with that HTTP status (403 by default). After `reader, writer = await protocol.accept()`, use `await reader.read()`, `await writer.write_bytes(data)` and `await writer.write_str(text)`. The reader and writer may progress concurrently, with at most one pending read and one pending write. The message kinds and limits are the same as 1.6.
- `writer.close(code=1000)` synchronously seals writes, retains the first valid code and permits reader progress. The close frame is emitted at application completion or explicit protocol close. Application failure after acceptance uses 1011; pre-accept failure returns a sanitized HTTP 500. Without a writer close code, ordinary completion sends an empty close frame. It is not an immediate wire-level close or delivery receipt.

For an echo application, run the example and connect a WebSocket client to `ws://127.0.0.1:8000/socket`. The same example serves HTTP paths including `/echo` and `/stream`.

This is an HTTP/1 preview, not full RSGI 2.0 conformance. WebSocket subprotocol negotiation, custom denial bodies or close reasons, callback bindings and other Python runtimes are not implemented. Native TLS, HTTP/2 and HTTP/3 are unchanged and not enabled. Existing request, response, admission and shutdown restrictions still apply.
