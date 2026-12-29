# Configuration reference

All four classes are exported by `eggdrop`. Constructors accept keyword-only settings after the application callable.

| Option | `Server` | `ThreadedServer` | `WSGIServer` |
|---|---|---|---|
| `host` | `"127.0.0.1"` | same | same |
| `port` | 8000 | 8000 | 8000 |
| `max_tasks` | 16 (1–256) | 16 (1–256, global) | determined by workers |
| `workers` | one serving loop | 2 (1–32, ≤ max_tasks) | 8 (1–32) |
| `app_factory` | N/A | False | N/A |
| `lifespan` | `"auto"` | `"auto"` | not applicable |
| `lifespan_timeout` | 10.0 s | 10.0 s | not applicable |

Only numeric loopback IPs are accepted. Use `port=0` to allocate a port automatically. Lifespan options are auto, on and off; timeouts must be positive finite numbers.

## RSGI settings

`RSGIServer(app, workers=1, app_factory=False, host="127.0.0.1", port=8000, max_tasks=16, lifecycle_timeout=10.0)`
uses the same global admission bounds as ThreadedServer. Each worker owns its asyncio
loop. `lifecycle_timeout` sets a startup-wait budget; synchronous lifecycle hooks
are cooperative, not force-stoppable. See [RSGI](../guides/rsgi.md).

The runtime currently sets a fixed 64 connection cap, 10-second handler and response-write timeouts, 3-second native graceful shutdown timeout and bounded body/header buffers. ASGI and RSGI upgraded connections share the same global app admission limit and have a 1 MiB WebSocket frame/message limit. These are internal limits, not exposed constructor tuning options.

## Lifecycle

- `await server.start()` binds the listener once readiness is established.
- `server.address` is the bound (host, port) tuple while running.
- `await server.shutdown()` drains the server and application workers. If uncooperative work prevents cleanup, a bounded error is reported; retry after the work exits. A server instance cannot be started a second time.
- Use `async with server:` for automatic startup and shutdown. Call lifecycle methods from the startup control event loop.

[Limits](limits.md)
