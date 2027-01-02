# EggDrop

EggDrop is a Rust-powered Python application server built on [EggServe](https://github.com/eggstack/eggserve). It runs ASGI and RSGI HTTP and WebSocket applications, plus WSGI HTTP applications over a shared HTTP/1.1 runtime, with bounded streaming, per-request admission and support for free-threaded CPython.

**Current status:** early development, local loopback operation only. Linux, Apple Silicon macOS and Windows have passed installed-wheel tests on CPython 3.12 and free-threaded 3.14. No registry package has been published. Do not expose the current server to untrusted public traffic.

## Install from source

Requires Rust 1.89+ and Python 3.11+. In a virtual environment:

```sh
git clone https://github.com/eggstack/eggdrop.git
cd eggdrop
python -m pip install maturin==1.14.1
maturin build --locked --interpreter python -o dist
python -m pip install dist/eggdrop-*.whl
```

On Windows, select the built wheel explicitly if the shell does not expand the wildcard. See the [installation guide](docs/installation.md) for ordinary and free-threaded builds.

## Run a server

```sh
python -m eggdrop examples.cli_apps:asgi --interface asgi --lifespan off
```

Open <http://127.0.0.1:8000/>. Press Ctrl-C to stop the example.
The installed `eggdrop` command is equivalent; see the [CLI guide](docs/guides/cli.md) for all four interface selections, import targets and resource options.

| Application | Server | Example |
|---|---|---|
| ASGI (one asyncio loop) | `Server` | [Hello world](examples/hello.py), [FastAPI](examples/fastapi_app.py), [WebSocket echo](examples/websocket_app.py), [Duplex echo](examples/duplex_app.py), [Path send](examples/pathsend_app.py) |
| ASGI (multiple asyncio loops) | `ThreadedServer` | [Threaded FastAPI](examples/threaded_fastapi.py) |
| WSGI (blocking worker threads) | `WSGIServer` | [Flask](examples/flask_app.py), [Django](examples/django_app.py) |
| RSGI 1.6 HTTP and WebSockets (one or more loop threads) | `RSGIServer` | [RSGI HTTP](examples/rsgi_app.py), [WebSocket echo](examples/rsgi_websocket_app.py) |
| RSGI 2.0 HTTP and WebSocket preview | `RSGIServer(..., rsgi_version="2.0")` | [RSGI 2.0 example](examples/rsgi2_app.py) |

For framework examples, use Python 3.12 or newer and install `requirements-framework.txt` in the same environment. Each example listens only on loopback. The guides explain application factories, lifecycle, worker limits, streaming and shutdown.

All four classes accept the same immutable `Limits` configuration for per-listener
connection and resource ceilings. See the [configuration reference](docs/reference/configuration.md)
and [runnable example](examples/limits_app.py). The optional
[`PreboundListener`](docs/reference/configuration.md#reserve-a-loopback-listener-before-startup)
reserves a loopback socket before application startup.

## Documentation

- [Installation](docs/installation.md)
- [ASGI applications](docs/guides/asgi.md)
- [WSGI applications](docs/guides/wsgi.md)
- [RSGI applications](docs/guides/rsgi.md)
- [Authenticated loopback reverse proxy](docs/guides/reverse-proxy.md)
- [Configuration reference](docs/reference/configuration.md)
- [Supported behavior and limits](docs/reference/limits.md)
- [Contributing and testing](docs/contributing.md)

An opt-in [RSGI 2.0 HTTP and WebSocket preview](docs/guides/rsgi.md#rsgi-20-http-and-websocket-preview) is available; RSGI 1.6 remains the default. Full RSGI 2.0 conformance, TLS, HTTP/2, HTTP/3 and public deployment are not supported in the current version.

## License

[Apache License 2.0](LICENSE). See [NOTICE](NOTICE).
