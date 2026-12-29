# WSGI applications

Use `eggdrop.WSGIServer` for synchronous WSGI applications. It runs each application, response iterator and close callback on a bounded blocking worker thread.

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

Runnable example: [Flask](../../examples/flask_app.py). It also provides a POST endpoint that echoes request data.

The number of workers (1–32) is also the global WSGI app admission limit. A saturated listener responds with 503 instead of indefinitely queuing app work. With multiple workers, the app and its dependencies must be thread-safe.

## Request and response semantics

- `wsgi.input` is a binary, demand-driven stream supporting read, readline, readlines, iteration and readinto. Declared and chunked request bodies are bounded at 1 MiB decoded. Canonical interrupted or oversized input raises rather than producing false EOF.
- CGI headers and paths preserve Latin-1 byte mappings; the client Proxy header is not exposed as HTTP_PROXY. `wsgi.input_terminated` indicates canonical decoded framing.
- `start_response` accepts the WSGI status and header list. Preserve ordering with imperative write calls and yielded bytes. Empty yields do not commit headers; write does. Hop-by-hop framing headers are runtime-owned.
- Closing an iterable releases its application admission slot only after actual cleanup, even on disconnect. A failed committed response is truncated without a second status.

EggDrop supports the bounded HTTP WSGI subset described here, verified using stdlib wsgiref and Flask/Werkzeug fixtures. It is not exhaustive PEP 3333 conformance. Threads cannot be forcibly stopped; shutdown reports non-cooperative work and permits retry after it exits.

[Configuration](../reference/configuration.md) · [Limits](../reference/limits.md)
