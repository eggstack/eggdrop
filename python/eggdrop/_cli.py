"""Foreground command-line server using the existing application adapters."""
import argparse
import asyncio
from contextlib import contextmanager
from dataclasses import fields
import importlib
from importlib.metadata import version
import ipaddress
import json
import math
import os
import signal
import sys
import tomllib

from . import Limits, ProxyPolicy, RSGIServer, Server, ThreadedServer, WSGIServer
from ._shutdown import validate_grace_timeout


_LIMIT_HELP = {
    "max_connections": "concurrent accepted connections",
    "max_request_body_bytes": "cumulative decoded request body bytes",
    "max_request_header_fields": "request header field count",
    "max_request_header_bytes": "aggregate request header bytes",
    "max_buffered_response_bytes": "buffered HTTP response bytes",
    "max_response_header_fields": "application HTTP response header count",
    "max_response_header_bytes": "application HTTP response header bytes",
    "max_websocket_message_bytes": "WebSocket message and frame bytes",
    "header_read_timeout": "request header read timeout in seconds",
    "body_read_timeout": "total request body read timeout in seconds",
    "handler_timeout": "precommit handler timeout in seconds",
    "response_write_timeout": "HTTP no-progress / WebSocket send timeout in seconds",
}


def _parser():
    parser = argparse.ArgumentParser(
        prog="eggdrop", description="Serve a Python application on a numeric loopback address."
    )
    parser.add_argument("--version", action="version", version=f"eggdrop {version('eggdrop')}")
    parser.add_argument("target", metavar="MODULE:ATTRIBUTE", nargs="?",
                        help="importable module and dotted application attribute")
    parser.add_argument("--config", metavar="PATH", help="read settings from a TOML file")
    parser.add_argument("--ready-json", action=argparse.BooleanOptionalAction, default=None,
                        help="emit a versioned JSON readiness line after startup")
    parser.add_argument("--interface",
                        choices=("asgi", "asgi-threaded", "wsgi", "rsgi"),
                        help="application interface; asgi uses one serving loop")
    parser.add_argument("--rsgi-version", choices=("1.6", "2.0"),
                        help="RSGI version (2.0 HTTP preview; default: 1.6)")
    parser.add_argument("--factory", action=argparse.BooleanOptionalAction, default=None,
                        help="synchronous zero-argument factory (asgi-threaded or rsgi)")
    parser.add_argument("--host", help="numeric loopback IP (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, help="port; 0 assigns one (default: 8000)")
    parser.add_argument("--workers", type=int,
                        help="loop threads (asgi-threaded: 2, rsgi: 1) or WSGI threads (8)")
    parser.add_argument("--max-tasks", type=int,
                        help="global application slots for ASGI/RSGI (default: 16)")
    parser.add_argument("--lifespan", choices=("auto", "on", "off"), help="ASGI lifespan mode (default: auto)")
    parser.add_argument("--lifespan-timeout", type=float, help="ASGI lifespan timeout (default: 10 s)")
    parser.add_argument("--lifecycle-timeout", type=float, help="RSGI lifecycle timeout (default: 10 s)")
    parser.add_argument("--graceful-shutdown-timeout", type=float,
                        help="application drain before shutdown in seconds (default: 0)")
    parser.add_argument("--proxy-peer", help="exact numeric loopback proxy IP")
    parser.add_argument("--proxy-token-env", metavar="NAME",
                        help="environment variable containing the proxy authentication token")
    group = parser.add_argument_group("listener limits")
    defaults = Limits()
    for field in fields(Limits):
        name = field.name
        default = getattr(defaults, name)
        group.add_argument(f"--{name.replace('_', '-')}", type=type(default),
                           help=f"{_LIMIT_HELP[name]} (default: {default})")
    return parser


_SERVER_TYPES = {
    "target": str, "interface": str, "factory": bool, "host": str, "port": int,
    "workers": int, "max_tasks": int, "lifespan": str, "rsgi_version": str,
    "lifespan_timeout": float, "lifecycle_timeout": float, "ready_json": bool,
    "graceful_shutdown_timeout": float, "proxy_peer": str, "proxy_token_env": str,
}
_MAX_CONFIG_BYTES = 64 * 1024


def _apply_config(parser, args):
    if args.config is not None:
        try:
            with open(args.config, "rb") as source:
                raw = source.read(_MAX_CONFIG_BYTES + 1)
            if len(raw) > _MAX_CONFIG_BYTES:
                parser.error("configuration file exceeds 64 KiB")
            config = tomllib.loads(raw.decode("utf-8"))
        except (OSError, ValueError, RecursionError):
            parser.error("cannot read configuration as UTF-8 TOML")
        if set(config) - {"server", "limits"}:
            parser.error("configuration permits only [server] and [limits] tables")
        defaults = Limits()
        limit_types = {field.name: type(getattr(defaults, field.name)) for field in fields(Limits)}
        for section, types in (("server", _SERVER_TYPES), ("limits", limit_types)):
            values = config.get(section, {})
            if not isinstance(values, dict):
                parser.error(f"configuration {section} must be a table")
            for key, value in values.items():
                if key not in types:
                    parser.error(f"unknown configuration key in [{section}]")
                expected = types[key]
                valid = type(value) in (int, float) if expected is float else type(value) is expected
                if not valid:
                    parser.error(f"invalid type for configuration [{section}].{key}")
                if expected is float:
                    try:
                        value = float(value)
                    except OverflowError:
                        parser.error(f"number out of range for configuration [{section}].{key}")
                if getattr(args, key) is None:
                    setattr(args, key, value)
    if args.host is None:
        args.host = "127.0.0.1"
    if args.port is None:
        args.port = 8000
    if args.factory is None:
        args.factory = False
    if args.ready_json is None:
        args.ready_json = False


def _validate(parser, args):
    if args.interface not in ("asgi", "asgi-threaded", "wsgi", "rsgi"):
        parser.error("--interface must be asgi, asgi-threaded, wsgi or rsgi")
    if args.target is None:
        parser.error("target must be MODULE:ATTRIBUTE with nonempty dotted identifiers")
    if args.lifespan not in (None, "auto", "on", "off"):
        parser.error("--lifespan must be auto, on or off")
    module, sep, attr = args.target.partition(":")
    if not sep or not all(part.isidentifier() for part in (*module.split("."), *attr.split("."))):
        parser.error("target must be MODULE:ATTRIBUTE with nonempty dotted identifiers")
    try:
        if "%" in args.host or not ipaddress.ip_address(args.host).is_loopback:
            raise ValueError
    except ValueError:
        parser.error("--host must be a numeric loopback IP")
    if not 0 <= args.port <= 65535:
        parser.error("--port must be between 0 and 65535")

    if args.interface == "asgi" and args.workers is not None:
        parser.error("--workers is not supported by asgi; use asgi-threaded")
    if args.factory and args.interface not in ("asgi-threaded", "rsgi"):
        parser.error("--factory requires asgi-threaded or rsgi")
    if args.interface == "wsgi" and args.max_tasks is not None:
        parser.error("--max-tasks is not supported by wsgi; use --workers")
    if args.interface not in ("asgi", "asgi-threaded") and (
        args.lifespan is not None or args.lifespan_timeout is not None
    ):
        parser.error("ASGI lifespan options require asgi or asgi-threaded")
    if args.rsgi_version is not None and (args.interface != "rsgi" or args.rsgi_version not in ("1.6", "2.0")):
        parser.error("--rsgi-version requires rsgi and version 1.6 or 2.0")
    if args.interface != "rsgi" and args.lifecycle_timeout is not None:
        parser.error("--lifecycle-timeout requires rsgi")

    max_tasks = 16 if args.max_tasks is None else args.max_tasks
    if not 1 <= max_tasks <= 256:
        parser.error("--max-tasks must be between 1 and 256")
    worker_default = {"asgi": 1, "asgi-threaded": 2, "rsgi": 1, "wsgi": 8}[args.interface]
    workers = worker_default if args.workers is None else args.workers
    maximum = 32 if args.interface == "wsgi" else min(32, max_tasks)
    if not 1 <= workers <= maximum:
        parser.error(f"--workers must be between 1 and {maximum}")
    for name in ("lifespan_timeout", "lifecycle_timeout"):
        value = getattr(args, name)
        if value is not None and (not math.isfinite(value) or not 0.05 <= value <= 60):
            parser.error(f"--{name.replace('_', '-')} must be a finite number in 0.05..60 seconds")

    try:
        args.graceful_shutdown_timeout = validate_grace_timeout(
            0 if args.graceful_shutdown_timeout is None else args.graceful_shutdown_timeout)
        if (args.proxy_peer is None) != (args.proxy_token_env is None):
            raise ValueError("--proxy-peer and --proxy-token-env must be used together")
        policy = None
        if args.proxy_peer is not None:
            if not args.proxy_token_env.isascii() or not args.proxy_token_env.isidentifier():
                raise ValueError("invalid proxy token environment variable name")
            policy = ProxyPolicy(args.proxy_peer, os.environ.get(args.proxy_token_env))
        limits = Limits(**{
            field.name: getattr(args, field.name)
            for field in fields(Limits) if getattr(args, field.name) is not None
        })
    except ValueError as exc:
        parser.error(str(exc))
    return module, attr, max_tasks, workers, limits, policy


def _make_server(args, config):
    module, attr, max_tasks, workers, limits, policy = config
    app = importlib.import_module(module)
    for part in attr.split("."):
        app = getattr(app, part)
    shared = {"host": args.host, "port": args.port, "limits": limits,
              "graceful_shutdown_timeout": args.graceful_shutdown_timeout, "proxy_policy": policy}
    if args.interface == "wsgi":
        return WSGIServer(app, workers=workers, **shared)
    if args.interface == "rsgi":
        timeout = 10.0 if args.lifecycle_timeout is None else args.lifecycle_timeout
        return RSGIServer(app, workers=workers, app_factory=args.factory,
                          max_tasks=max_tasks, lifecycle_timeout=timeout,
                          rsgi_version=args.rsgi_version or "1.6", **shared)
    lifespan = args.lifespan or "auto"
    timeout = 10.0 if args.lifespan_timeout is None else args.lifespan_timeout
    asgi = {**shared, "max_tasks": max_tasks, "lifespan": lifespan, "lifespan_timeout": timeout}
    if args.interface == "asgi-threaded":
        return ThreadedServer(app, workers=workers, app_factory=args.factory, **asgi)
    return Server(app, **asgi)


def _report(message, error=None):
    if error is not None:
        detail = "".join(c if c.isprintable() else " " for c in str(error)[:1024])
        message += f": {type(error).__name__}: {detail}"
        for note in getattr(error, "__notes__", ()):
            message += ": " + "".join(c if c.isprintable() else " " for c in note[:1024])
    print(f"eggdrop: {message}", file=sys.stderr, flush=True)


@contextmanager
def _signals(stop):
    loop = asyncio.get_running_loop()
    previous = {}

    def mark_stop(_number, _frame):
        loop.call_soon_threadsafe(stop.set)

    try:
        signals = [signal.SIGINT, signal.SIGTERM]
        if hasattr(signal, "SIGBREAK"):
            signals.append(signal.SIGBREAK)
        for sig in signals:
            previous[sig] = signal.signal(sig, mark_stop)
        yield
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)


async def _shutdown(server):
    try:
        await server.shutdown()
    except Exception as error:
        # Report before asyncio.run drains any residual application work.
        _report("shutdown failed; application work may still be running", error)
        return False
    return True


def _terminal(server):
    native = server._server
    return server._shutdown_task is not None or (native is not None and native.finished)


async def _serve(args, config):
    stop = asyncio.Event()
    with _signals(stop):
        try:
            server = _make_server(args, config)
        except Exception as error:
            _report("cannot load application", error)
            return 1
        await asyncio.sleep(0)
        if stop.is_set():
            return 0

        requested = asyncio.create_task(stop.wait())
        startup = asyncio.create_task(server.start())
        try:
            while not startup.done() and not stop.is_set():
                await asyncio.wait({startup, requested}, timeout=0.25,
                                   return_when=asyncio.FIRST_COMPLETED)
            if stop.is_set() and not startup.done():
                startup.cancel()
            try:
                await startup
            except asyncio.CancelledError as error:
                if not stop.is_set():
                    raise
                cleaned = await _shutdown(server)
                if getattr(error, "__notes__", ()):
                    _report("startup cancellation cleanup failed", error)
                    return 1
                return 0 if cleaned else 1
            except Exception as error:
                _report("startup failed", error)
                return 1

            if not stop.is_set() and not _terminal(server):
                host, port = server.address
                if args.ready_json:
                    print(json.dumps({"event": "eggdrop.ready", "version": 1,
                                      "host": host, "port": port}, separators=(",", ":")), flush=True)
                else:
                    host = f"[{host}]" if ":" in host else host
                    print(f"EggDrop listening on http://{host}:{port} ({args.interface})", flush=True)

            while not stop.is_set() and not _terminal(server):
                await asyncio.wait({requested}, timeout=0.25)
            requested_stop = stop.is_set()
            if not await _shutdown(server):
                return 1
            if not requested_stop:
                _report("server shut down unexpectedly")
                return 1
            return 0
        finally:
            requested.cancel()
            await asyncio.gather(requested, return_exceptions=True)


def main(argv=None):
    parser = _parser()
    args = parser.parse_args(argv)
    _apply_config(parser, args)
    config = _validate(parser, args)
    # Match module invocation when the installed console executable is used.
    cwd = os.getcwd()
    if cwd not in sys.path:
        sys.path.insert(0, cwd)
    try:
        return asyncio.run(_serve(args, config))
    except KeyboardInterrupt:
        return 130
    except Exception as error:
        _report("foreground server failed", error)
        return 1
