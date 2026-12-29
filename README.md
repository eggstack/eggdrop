# EggDrop

Experimental downstream application-server project using the published
`eggserve-server = 0.5.3` and `eggserve-primitives = 0.2.5` crates, not a
fork or modification of EggServe. Apache-2.0; no package publication yet.

## Current milestone: ASGI and WSGI over the shared H1 runtime (M2c)

- One Tokio network runtime and listener. The default `Server` still uses
  one application asyncio loop; opt-in `ThreadedServer` runs independent
  application loops on separate Python threads. Rust owns parsing, framing,
  connection deadlines and global service admission.
- PyO3 schedules work onto the application loop via a small blocking task.
  It does **not** wait for the Python coroutine on a Tokio worker or blocking
  thread. A Rust one-shot delivers a buffered response or a stream head
  and owned receiver to the service.
- Application admission stays bounded independently of the transport permit.
  The Python task retains its permit even if the HTTP waiter is gone.
- One MiB cumulative decoded request limit (declared oversized requests
  rejected before application dispatch) and one MiB single-event response
  bound, 100 response headers/32 KiB, binary duplicate-preserving headers.
  Inbound request bodies use EggServe's canonical streaming policy. Each
  Python receive() requests one chunk of at most 64 KiB. No background
  prefetch: one read demand at a time, with at most one retained canonical
  frame remainder bounded by the cumulative body limit. The runtime does
  not poll an upload when the application has not asked for it. Normal EOF
  yields one terminal empty-body event, never a false EOF on truncated or
  oversized input. Cancelled receive calls preserve their pending result
  for the next receive. Early responses abandon unread input and EggServe
  closes the connection when framing is incomplete. No full-duplex
  request/response streaming after response start yet.
- Sanitized pre-commit 500s for application errors.
- Multi-event response bodies use EggServe's canonical pull-driven response
  stream. Four 64 KiB chunks (256 KiB of queued bridge payload per active
  response), plus the producer's own chunk and transport/socket buffers,
  bound the cross-runtime queue. On backpressure a one-shot capacity wake
  schedules the owning event loop; no blocking thread waits for a chunk.
  Stream commitment begins at the first body event with more_body=true.
  Explicit stream lengths use EggServe's known-length contract; otherwise
  EggServe selects framing. An incomplete producer closes the stream on error
  instead of sending a second HTTP response. HEAD/body-forbidden statuses
  keep the buffered path. A final ASGI body completes the response before
  the application exits, allowing Starlette background callbacks. Normal
  declared-length exhaustion is distinguished from early peer abort at
  the canonical stream boundary (not confirmation of peer receipt).
  Late receive calls wake with http.disconnect without canceling the app
  on normal response completion. Application ownership and admission
  remain separate from wire completion; permits release explicitly after
  coroutine cleanup, not after GC of a captured callback or traceback.
- Local loopback only, no TLS, HTTP/2, HTTP/3, RSGI, WebSocket,
  full-duplex streaming, trailers or full ASGI conformance yet. Single-event
  responses are buffered until the final body event, not app return.
  Background work retains a bounded admission slot until it returns or is
  cooperatively cancelled; a separate background timeout policy and
  long-lived streaming shutdown qualification remain open.
- Native one-shot disconnect notification replaces the initial 25 ms
  polling. A request guard covers disconnect, deadline, dispatcher failure
  and service future drop; late registration observes prior cancellation.
  A short blocking callback schedules the owning loop's event; it never
  executes application I/O or waits for a Python coroutine. A coroutine that
  ignores cancellation retains its app permit; it cannot be forcibly stopped
  inside the process.
- ASGI lifespan 2.0 runs in the serving asyncio loop, with startup before
  native bind, per-request shallow state copies, and shutdown after HTTP
  tasks have drained. `lifespan="auto"` (default) permits a legacy app to
  raise or return before acknowledging startup, discards its partial state,
  and sends no further lifespan events. Use `lifespan="on"` when startup is
  required; unsupported applications fail rather than silently serving.
  `lifespan="off"` opts out. Explicit failed events and startup timeout fail
  in either active mode. `lifespan_timeout=10.0` bounds startup and shutdown
  separately, with a short cooperative cancellation wait. Failed-event
  messages are bounded local Python errors, never HTTP responses.
  Successful startup is cleaned up if native bind fails. Unexpected exit
  of the running lifespan stops admission and drains the server.
  Concurrent shutdown callers share shielded cleanup; cancellation-resistant
  HTTP tasks retain their state and postpone normal lifespan shutdown until
  the caller retries after they finish. Cannot force-stop arbitrary Python
  code; a process supervisor remains future work.
- Threaded workers use rotating least-loaded dispatch. The single native
  application semaphore bounds all queued and active requests across loops;
  every request remains on its selected loop through streaming, cancellation
  and cleanup. Each worker runs its own lifespan startup, shallow HTTP
  state copy and shutdown. All workers must be ready before the native
  listener binds. A failed startup or bind drains ready workers; an
  unexpected running lifespan exit closes admission and drains the server.
  Shutdown closes the shared listener before worker cleanup and supports
  retry when a worker task refuses cancellation. Daemon serving threads are
  not process isolation; a blocked loop cannot be force-stopped, and
  explicit shutdown is required. A shared app must be thread-safe; prefer
  a synchronous per-worker factory for independent framework app instances.
- Module declares `gil_used = false`; require actual free-threaded installed
  and concurrent-state tests before support claims.

## WSGI applications

```python
import asyncio
from flask import Flask
from eggdrop import WSGIServer

app = Flask(__name__)

@app.get("/")
def hello():
    return "Hello from EggDrop"

async def main():
    async with WSGIServer(app, port=8000, workers=8):
        await asyncio.Event().wait()

asyncio.run(main())
```

The WSGI adapter runs synchronous callable/iteration/close on a distinct
blocking Python thread lane. It uses the same native EggServe listener,
request framing, backpressure, deadlines and admission semaphore as ASGI.
`workers` (1–32) sets both thread count and admission slots; an application
must be thread-safe when more than one worker serves it. Overload receives
503 rather than an unbounded executor backlog.

- Binary, on-demand `wsgi.input` supports read, readline, iteration,
  readlines and readinto, with the existing one MiB decoded-body cap.
  `wsgi.input_terminated` is true because the canonical body stream
  distinguishes successful EOF from failed or interrupted input. An app
  can reject `Expect: 100-continue` before reading the upload.
- CGI metadata preserves Latin-1 path/query/header bytes; duplicate request
  fields combine according to CGI conventions (Cookie uses a semicolon).
  The client Proxy header is never promoted to HTTP_PROXY.
- `start_response` supports pre-commit exc_info replacement, imperative
  write and iterable byte order, duplicate response headers, bounded streaming
  and exactly one close call on returned iterables. Empty yields do not
  commit; write (even empty) commits. Runtime framing is authoritative;
  invalid declared lengths and hop-by-hop headers fail closed. HEAD retains
  the equivalent representation length without sending or allocating it.
- Response completion can precede iterator cleanup; admission does not.
  Disconnect cancels pending bridge I/O and wakes the blocking thread; its
  slot is retained until application code and close actually return.
  Shutdown reports uncooperative tasks, and can be retried after they exit.
  No Python thread is forcibly killed. The process supervisor remains future
  work. The bridge still does not support full-duplex uploads/downloads,
  WebSockets, TLS, HTTP/2, or HTTP/3. Status reason phrases and framing remain
  canonical EggServe values; HEAD/body-forbidden bodies use the shared
  buffered completion path, so early header flush is not promised there.
  This is a bounded WSGI 1.0 implementation with real validator and Flask
  fixtures, not a claim of exhaustive WSGI conformance.

## Local test

With Rust 1.89+, Python 3.11+, and maturin 1.14.1 installed in a fresh venv:

```sh
cargo check --locked
maturin build --locked --interpreter python -o dist
pip install dist/*.whl
python -m unittest discover -s tests -v
python examples/hello.py
```

Connect to http://127.0.0.1:8000/ from another terminal. Explicit shutdown
required; never use this proof to serve untrusted public traffic.

## Opt-in threaded ASGI

```python
import asyncio
from eggdrop import ThreadedServer

def create_app():
    from fastapi import FastAPI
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

`workers` is limited to 1–32 and cannot exceed the global `max_tasks`
(1–256); these are prototype limits, not tuned production defaults.
Ordinary Python may overlap I/O but retains its GIL. Use a free-threaded
interpreter and compatible dependencies for CPU parallelism. The local
qualification records thread-CPU/wall measurements, not a throughput
benchmark or a portable performance guarantee.

## Roadmap

1. **M0:** installable, tested local bounded H1 ASGI proof against registry
   crates. Exact lock and CI. State this as an experimental subset.
2. **M1:** Native event bridge with bounded byte and message budgets, separate
   response-head and streaming body commitment, terminal error/disconnect
   wakeups, one-shot cancellation, deferred trailers and task lifetime.
   No blocking thread waits for chunk I/O. ASGI 2.5 HTTP wire suite and framework tests.
   M1a native disconnect wakeups and M1b bounded response streaming are
   implemented, including response completion independent of app cleanup.
   M1c adds bounded demand-driven request streaming.
3. **M2:** N Python loop threads, bounded dispatch and per-loop lifespan/state;
   startup readiness, shutdown drain, and cooperative cancellation. M2a
   implements the single serving-loop lifespan/state contract; M2b adds
   opt-in multiple serving loops and local free-threaded CPU-overlap evidence.
   M2c adds a qualified bounded WSGI blocking worker lane. Next: RSGI native typed interface,
   independent tests, and more extensive cross-loop resource qualification.
4. **M3:** WebSocket codec on EggServe's tunnel capability; supervisor, worker
   restart, prebound listeners, Unix sockets, user-facing CLI/config, metrics,
   meaningful load/soak/chaos tests. Never claim thread-kill isolation.
5. **M4:** platform artifact matrix, verified ordinary and free-threaded
   wheels including 3.14t, look at 3.15t and aarch64. H2/H3/PQC through
   separately qualified upstream runtime/transport gates. No public exposure
   before explicit security review and release qualification.

Architecture references: [EggServe downstream service contract](https://github.com/eggstack/eggserve/blob/700565fe4d44ec24abbac2189c22bee6a676982f/docs/downstream-app-server.md),
[ASGI](https://asgi.readthedocs.io/en/latest/specs/www.html),
[WSGI](https://peps.python.org/pep-3333/),
[RSGI](https://github.com/emmett-framework/granian/blob/master/docs/spec/RSGI.md),
[PyO3 free threading](https://pyo3.rs/v0.30.1/free-threading.html).

Optional framework witness: install `requirements-framework.txt` to exercise
FastAPI JSON request parsing and validation. The CI draft requires it.
See QUALIFICATION.md for exact initial local proof, not release evidence.
