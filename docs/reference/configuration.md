# Configuration reference

All four classes are exported by `eggdrop`. The [command-line server](../guides/cli.md) exposes the same listener settings as flags. Constructors accept keyword-only settings after the application callable.

| Option | `Server` | `ThreadedServer` | `WSGIServer` |
|---|---|---|---|
| `host` | `"127.0.0.1"` | same | same |
| `port` | 8000 | 8000 | 8000 |
| `listener` | None | same | same |
| `max_tasks` | 16 (1–256) | 16 (1–256, global) | determined by workers |
| `workers` | one serving loop | 2 (1–32, ≤ max_tasks) | 8 (1–32) |
| `app_factory` | N/A | False | N/A |
| `lifespan` | `"auto"` | `"auto"` | not applicable |
| `lifespan_timeout` | 10.0 s | 10.0 s | not applicable |
| `limits` | `Limits()` | same | same |
| `graceful_shutdown_timeout` | 0 s | same | same |
| `proxy_policy` | None | same | same |

Only numeric loopback IPs are accepted. Use `port=0` to allocate a port automatically. Lifespan options are auto, on and off; timeouts must be positive finite numbers.

## RSGI settings

`RSGIServer(app, workers=1, app_factory=False, host="127.0.0.1", port=8000, max_tasks=16, lifecycle_timeout=10.0, limits=None, listener=None, graceful_shutdown_timeout=0, proxy_policy=None)`
uses the same global admission bounds as ThreadedServer. Each worker owns its asyncio
loop. `lifecycle_timeout` sets a startup-wait budget; synchronous lifecycle hooks
are cooperative, not force-stoppable. See [RSGI](../guides/rsgi.md).

## Authenticated reverse proxy

All four classes accept an optional immutable `ProxyPolicy(peer, token)`. With
no policy, transport client and scheme are unchanged. With a policy, the exact
loopback peer and bearer token are required before applications are scheduled;
validated single-hop client and scheme metadata replace the transport values.
See the [reverse-proxy guide](../guides/reverse-proxy.md) for the required
headers, secret handling, and deployment limits.

## Reserve a loopback listener before startup

All four constructors accept an optional `listener=eggdrop.PreboundListener()`,
instead of `host` and `port`. A listener reserves a numeric loopback IP and TCP port
immediately; its default port is zero (allocate an unused port).

```python
from eggdrop import PreboundListener, Server

listener = PreboundListener("127.0.0.1", 0)
try:
    print(listener.address)
    async with Server(app, listener=listener) as server:
        assert server.address == listener.address
        assert not listener.available
        # The server owns the bound socket now.
        await serve_until_stopped()
finally:
    listener.close()
```

The handle transfers exactly once, after application readiness and native validation.
Before transfer, `available` is true and `close()` or dropping the last handle releases
the reservation. After transfer the handle remains unavailable and retains only its
original address; its `close()` does not stop the running server. A startup failure before
transfer leaves the reservation with its caller; a native startup failure after transfer
closes the socket and the handle cannot be reused. Shutdown closes the server-owned
listener. Use a new handle for another server. `listener` cannot be combined with an
explicit `host` or `port`.

This is in-process reservation, not an arbitrary socket/descriptor conversion,
cross-process activation or restart supervisor. Public and wildcard addresses are
rejected. See the [runnable example](../../examples/prebound_app.py).

## Per-listener resource limits

Pass an immutable `eggdrop.Limits` instance to any of the four server
constructors. Omitting it preserves the defaults. Every value is validated
before startup and checked again by the native bridge; all workers share the
same per-listener limits. This does not create a queue or an extra worker pool.

```python
from eggdrop import Limits, ThreadedServer

limits = Limits(max_connections=32, max_request_body_bytes=256 * 1024,
                max_websocket_message_bytes=128 * 1024,
                handler_timeout=5.0, response_write_timeout=5.0)
server = ThreadedServer(app, workers=2, max_tasks=16, limits=limits)
```

| Limits field | Default | Allowed range |
|---|---:|---:|
| `max_connections` | 64 | 1–256 |
| `max_request_body_bytes` | 1 MiB | 1 byte–1 MiB |
| `max_request_header_fields` | 100 | 1–100 |
| `max_request_header_bytes` | 32 KiB | 1–32 KiB |
| `max_buffered_response_bytes` | 1 MiB | 1 byte–1 MiB |
| `max_response_header_fields` | 100 | 1–100 |
| `max_response_header_bytes` | 32 KiB | 1 byte–32 KiB |
| `max_websocket_message_bytes` | 1 MiB | 128 bytes–1 MiB |
| `header_read_timeout` | 10 s | 0.05–60 s |
| `body_read_timeout` | 30 s | 0.05–60 s |
| `handler_timeout` | 10 s | 0.05–60 s |
| `response_write_timeout` | 10 s | 0.05–60 s |

Counts and sizes require integers; timeouts require finite numeric seconds.
Booleans are not numbers for this API. Request/response byte ceilings can
be lowered, not raised beyond the existing bounded implementation. The
connection cap may be increased up to 256. Native connection saturation
closes new sockets; it does not queue them in application memory. App
admission remains `max_tasks` (ASGI/RSGI) or `workers` (WSGI); it is
independent of the connection cap and holds until application cleanup.
Request body deadlines bound total consumption time. The handler timeout
bounds native precommit invocation, not the entire lifetime of a streaming
response or accepted WebSocket. The response-write timeout is the HTTP
transport no-progress deadline and the maximum duration of a WebSocket
application-message write. The WebSocket size limit applies to both an
incoming frame and a reassembled message, and to outgoing application
messages. The minimum allows control-frame payloads within the limit.

The response header limits apply to application HTTP response headers, not
runtime-added fields or WebSocket upgrade headers. The buffered response
limit does not cap the total length of streaming or file responses. The
native 64 KiB stream chunk size, four-chunk queue, 8 KiB/32-field WebSocket
handshake ceiling, 1-second close-frame grace, 60-second HTTP connection
lifetime ceiling and 3-second native graceful shutdown timer remain fixed.
The application cleanup and lifespan budgets are separate and do not
force-stop Python work.

See [limits](limits.md) and [the runnable limits example](../../examples/limits_app.py).

## Lifecycle

All four adapters support `graceful_shutdown_timeout`, a finite number of seconds
from 0 to 60 (default 0). A positive value seals new HTTP and WebSocket
application admission before waiting up to that budget for admitted work and
precommit service dispatches to finish. New work is refused with HTTP 503 while
the listener remains open; already admitted WebSockets may continue exchanging
messages until they close or the grace expires. Normal request deadlines remain
in effect. On exhaustion or an unexpected runtime/lifespan failure the ordinary
native cancellation and cleanup path takes over. An idle, sealed server does not
wait out the full grace. This is a cooperative application drain, not an absolute
process-exit or peer-delivery guarantee: EggServe still owns final socket writes,
its fixed native shutdown budget and the separate Python cleanup/lifespan budgets.
Uncooperative Python work cannot be force-stopped. The default zero retains the
immediate cancellation behavior.

```python
server = ThreadedServer(app, workers=2, graceful_shutdown_timeout=5)
await server.start()
# On a stop request, allow admitted work up to five seconds before cancellation.
await server.shutdown()
```

- `await server.start()` binds the listener once readiness is established.
- `server.address` is the bound (host, port) tuple while running.
- `await server.shutdown()` drains the server and application workers. If uncooperative work prevents cleanup, a bounded error is reported; retry after the work exits. A server instance cannot be started a second time.
- Use `async with server:` for automatic startup and shutdown. Call lifecycle methods from the startup control event loop.

[Limits](limits.md)
