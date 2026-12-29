# Supported behavior and limits

EggDrop is currently loopback-only HTTP/1.1, using EggServe's native parser, framing, deadlines and listener.

| Resource | Default limit |
|---|---|
| Connections | 64 |
| App admission | `max_tasks` for ASGI/RSGI; `workers` for WSGI |
| Decoded request body | 1 MiB cumulative |
| ASGI buffered response | 1 MiB |
| Stream chunk | 64 KiB |
| Native queued response payload | four 64 KiB chunks per streaming response, plus producer/HTTP/socket buffers |
| Response header fields | 100, at most 32 KiB of header bytes |
| Header / handler / response-write timeout | 10 seconds each |
| Total request-body timeout | 30 seconds |
| WebSocket messages and frames | 1 MiB each |
| WebSocket handshake fields | 32, at most 8 KiB including server-generated fields |
| WebSocket active tunnels | max_tasks, also subject to shared app admission |
| WebSocket native pending receive | one complete message plus codec and socket buffers |
| WebSocket send completion timeout | 10 seconds |
| Native graceful shutdown timeout | 3 seconds |

ASGI streaming retains one demand-driven upload reader through response commitment. The existing request body limit and native body-read deadline still apply; unread input is abandoned on final response.

The `Limits` configuration object can change connection, request-body/header, buffered response/header, WebSocket message/frame and selected deadline bounds, within the ranges in the [configuration reference](configuration.md). All four server classes share these per-listener limits; app admission remains independently bounded.

ASGI and RSGI WebSockets share native limits and application admission. RSGI 1.6 uses empty close frames and denies before acceptance with an HTTP status; its stable interface does not select subprotocols or expose custom close codes.

Native admission and wire lifetime are distinct: disconnect or response completion does not free an app slot until the application has stopped, including cleanup. There is no force-kill of Python threads or coroutines. Declared HEAD representation length does not allocate payload; body-forbidden responses use canonical suppression. Application exceptions are sanitized before commitment, while errors after commitment close the incomplete stream.

## Unsupported behavior

- Public bind addresses, TLS, HTTP/2, HTTP/3, RSGI 2.0, WSGI WebSockets, WebSocket extensions including custom HTTP denial responses, response trailers and full-duplex uploading/downloading for WSGI/RSGI.
- Multiprocess supervision and process-isolation guarantees.
- Arbitrary custom status reason phrases or hop-by-hop application framing.
- Full conformance across every ASGI, WSGI or RSGI implementation or deployment environment.

The existing tested matrix is ordinary and free-threaded CPython 3.12 and 3.14t on Linux, Apple Silicon macOS and Windows. Free-threaded CPU parallel execution was demonstrated under the test conditions, not a performance guarantee for arbitrary applications.

[Configuration](configuration.md)
