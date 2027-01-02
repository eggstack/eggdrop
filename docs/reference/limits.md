# Supported behavior and limits

EggDrop is currently loopback-only HTTP/1.1, using EggServe's native parser, framing, deadlines and listener. The opt-in [authenticated reverse-proxy policy](../guides/reverse-proxy.md) rewrites client and scheme metadata only after validation; it does not widen network exposure or native limits.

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

ASGI streaming retains one demand-driven upload reader through response commitment. The existing request body limit and native body-read deadline still apply; unread input is abandoned on final response. Interrupting an ASGI receive leaves its outstanding native demand intact for the next receive. Upload reads reuse one request-lifetime completion signal; canceling a waiter does not cancel that signal.

The `Limits` configuration object can change connection, request-body/header, buffered response/header, WebSocket message/frame and selected deadline bounds, within the ranges in the [configuration reference](configuration.md). All four server classes share these per-listener limits; app admission remains independently bounded.

ASGI and RSGI WebSockets share native limits and application admission. RSGI 1.6 uses empty close frames and denies before acceptance with an HTTP status; its stable interface does not select subprotocols or expose custom close codes. Opt-in RSGI 2.0 has a split reader/writer and an explicit writer close code, with the same bounded underlying WebSocket transport.

ASGI HTTP path-send uses EggServe's descriptor-backed regular-file response,
not the buffered-response allocation. It accepts one trusted absolute path,
retains the existing response header and write-deadline limits, and does not
claim zero-copy, filesystem confinement or path traversal prevention.
Interrupted file-open work retains admission until it finishes.

Native admission and wire lifetime are distinct: disconnect or response completion does not free an app slot until the application has stopped, including cleanup. There is no force-kill of Python threads or coroutines. Declared HEAD representation length does not allocate payload; body-forbidden responses use canonical suppression. Application exceptions are sanitized before commitment, while errors after commitment close the incomplete stream.

## Local application admission

All four server classes expose `server.admission`, a read-only `eggdrop.AdmissionSnapshot` value while the native listener exists. Read it after startup, before shutdown clears the listener. It raises `RuntimeError` if no native listener exists; a previously captured value remains an unchanged snapshot.

```python
from eggdrop import AdmissionSnapshot

snapshot: AdmissionSnapshot = server.admission
print(snapshot.owned, snapshot.capacity, snapshot.accepting)
print(snapshot.http_admitted, snapshot.http_rejected)
print(snapshot.websocket_admitted, snapshot.websocket_rejected)
```

- `capacity`, `available` and `owned` describe the **shared HTTP/WebSocket application semaphore**. Owned slots are `capacity - available` and include applications still cleaning up after their wire response or socket has completed.
- `accepting` is false after admission is sealed for an opt-in application drain. Existing app slots remain owned until cleanup; a sealed gate cannot be reopened.
- `http_admitted` and `websocket_admitted` count successful application-slot acquisitions. These can include a request which later fails validation, dispatch or application execution.
- `http_rejected` and `websocket_rejected` count failed application-slot acquisitions producing an application-capacity HTTP 503. They are not total HTTP 503 counters: connection limits, parser/framing, transport-level in-flight limits, shutdown-gate rejections and application-generated responses are outside this measurement. WSGI does not negotiate WebSocket upgrades.
- Counters begin at zero for each native listener and saturate monotonically. The gauge comes from one semaphore observation; counters are independent atomic observations, so a concurrent snapshot is approximate and not a transaction. This is application admission, not a count of network connections or Python tasks.

The snapshot is available to local Python code only; EggDrop does not expose an HTTP metrics endpoint or change admission, release, deadlines or binding behavior.

All four server classes also expose the read-only boolean `server.serving`.
It observes whether startup has completed, the native listener owner is still
running, and admission is open with no shutdown in progress. It is false
before startup, during shutdown (including graceful drain) and after native
listener termination, even if the admission semaphore itself remains open.
Exhausting application slots does not make it false. This is an instantaneous
local observation, not an application health check or a guarantee that a
subsequent request will succeed; use independent application health probes
for ongoing deployment readiness.

To exercise the application cap and recovery locally from a source checkout
with the wheel installed, run the bounded pressure fixture:

```sh
python -m unittest discover -s tests -p test_pressure.py -v
```

It uses the OS-assigned loopback port and two application slots in each
adapter. Four rounds deliberately hold both requests before response-start,
then hold application cleanup after both wire responses have completed.
Three additional requests in each phase receive 503. The first phase exercises
EggServe's service cap, which does not increment EggDrop's application-rejection
counter. The second exercises the separate application cap while both slots
are still owned. Each round releases cleanup and verifies recovery with another
successful request. Counters are checked only at controlled boundaries; this
is not a throughput or latency benchmark. No external service or public
listener is needed.

## Unsupported behavior

- Public bind addresses, TLS, HTTP/2, HTTP/3, full RSGI 2.0 conformance, WSGI WebSockets, WebSocket extensions including custom HTTP denial responses, response trailers and full-duplex uploading/downloading for WSGI/RSGI.
- Multiprocess supervision and process-isolation guarantees.
- Arbitrary custom status reason phrases or hop-by-hop application framing.
- Full conformance across every ASGI, WSGI or RSGI implementation or deployment environment.

The existing tested matrix is ordinary and free-threaded CPython 3.12 and 3.14t on Linux, Apple Silicon macOS and Windows. Free-threaded CPU parallel execution was demonstrated under the test conditions, not a performance guarantee for arbitrary applications.

[Configuration](configuration.md)
