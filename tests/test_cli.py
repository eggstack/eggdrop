"""Installed module and console entry point, real child process and sockets."""
import asyncio
from contextlib import asynccontextmanager
import json
import os
from pathlib import Path
import re
import shutil
import signal
import sys
import sysconfig
import tempfile
import unittest

from eggdrop import _native
from test_examples import decode
from test_wire import request

GET = b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
POST_EXCESS = (b"POST / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n"
               b"Content-Length: 257\r\n\r\n")
FIXTURE = Path(__file__).with_name("cli_fixture_app.py")
READY = re.compile(rb"EggDrop listening on http://127\.0\.0\.1:(\d+) \(([^)]+)\)")


class CLI(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.directory = Path(self.tmp.name)
        shutil.copyfile(FIXTURE, self.directory / "fixture_app.py")
        self.events = self.directory / "events"
        self.stop_file = self.directory / "stop"
        self.release = self.directory / "release"
        self.env = os.environ.copy()
        self.env.pop("PYTHONPATH", None)
        self.env.update(EGGDROP_TEST_EVENTS=str(self.events),
                        EGGDROP_TEST_STOP=str(self.stop_file),
                        EGGDROP_TEST_RELEASE=str(self.release))
        self.module = [sys.executable, "-m", "eggdrop"]
        script = "eggdrop.exe" if os.name == "nt" else "eggdrop"
        self.console = [str(Path(sysconfig.get_path("scripts")) / script)]

    async def launch(self, args, *, console=False):
        return await asyncio.create_subprocess_exec(
            *(self.console if console else self.module), *args,
            cwd=self.directory, env=self.env, stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )

    async def result(self, args, *, console=False):
        p = await self.launch(args, console=console)
        try:
            out, err = await asyncio.wait_for(p.communicate(), 10)
            return p.returncode, out, err
        finally:
            if p.returncode is None:
                p.kill()
                await p.wait()

    @asynccontextmanager
    async def child(self, args, *, console=False):
        self.stop_file.unlink(missing_ok=True)
        self.release.unlink(missing_ok=True)
        self.events.unlink(missing_ok=True)
        p = await self.launch(args, console=console)
        try:
            yield p
        finally:
            self.release.touch()
            if p.returncode is None:
                try:
                    p.kill()
                except ProcessLookupError:
                    pass
                await asyncio.wait_for(p.wait(), 5)

    async def ready(self, process, interface):
        async with asyncio.timeout(12):
            while line := await process.stdout.readline():
                if match := READY.fullmatch(line.strip()):
                    self.assertEqual(match[2].decode(), interface)
                    return ("127.0.0.1", int(match[1]))
        stderr = await process.stderr.read()
        self.fail(f"child stopped before readiness: {stderr!r}")

    async def ready_json(self, process):
        async with asyncio.timeout(12):
            while line := await process.stdout.readline():
                try:
                    record = json.loads(line)
                except (UnicodeError, ValueError):
                    continue
                if not isinstance(record, dict) or record.get("event") != "eggdrop.ready":
                    continue
                self.assertEqual(set(record), {"event", "version", "host", "port"})
                self.assertEqual(record["version"], 1)
                self.assertEqual(record["host"], "127.0.0.1")
                self.assertIs(type(record["port"]), int)
                self.assertTrue(0 < record["port"] <= 65535)
                return (record["host"], record["port"])
        self.fail("child stopped before JSON readiness")

    def stop(self, process, *, interrupt=False):
        if os.name == "nt":
            self.stop_file.touch()
        else:
            process.send_signal(signal.SIGINT if interrupt else signal.SIGTERM)

    def read_events(self):
        return self.events.read_text(encoding="utf-8").splitlines() if self.events.exists() else []

    async def wait_event(self, event):
        async with asyncio.timeout(10):
            while event not in self.read_events():
                await asyncio.sleep(0.05)

    def assert_gil(self, payload, interface):
        report = json.loads(payload)
        free_threaded = bool(sysconfig.get_config_var("Py_GIL_DISABLED"))
        self.assertEqual(report, {
            "interface": interface,
            "free_threaded": free_threaded,
            "gil_at_import": not free_threaded,
            "gil_at_request": not free_threaded,
        })

    async def test_rsgi2_cli_and_toml_selector(self):
        config = self.directory / "rsgi2.toml"
        config.write_text('[server]\ninterface = "rsgi"\nrsgi_version = "2.0"\n'
                          'target = "fixture_app:rsgi2"\nport = 0\n', encoding="utf-8")
        for args in (["fixture_app:rsgi2", "--interface", "rsgi", "--rsgi-version", "2.0", "--port", "0"],
                     ["--config", str(config)]):
            async with self.child(args) as process:
                address = await self.ready(process, "rsgi")
                status, data = decode(await request(address, GET))
                self.assertEqual(status, 200)
                self.assert_gil(data, "rsgi2")
                self.stop(process)
                await asyncio.wait_for(process.wait(), 10)
                self.assertEqual(process.returncode, 0)
        self.events.unlink(missing_ok=True)
        code, _, err = await self.result(["fixture_app:rsgi2", "--interface", "asgi", "--rsgi-version", "2.0"])
        self.assertNotEqual(code, 0)
        self.assertIn(b"--rsgi-version requires rsgi", err)
        self.assertFalse(self.events.exists())

    async def test_help_console_and_version(self):
        for console in (False, True):
            code, out, err = await self.result(["--help"], console=console)
            self.assertEqual((code, err), (0, b""))
            for token in (b"MODULE:ATTRIBUTE", b"asgi-threaded", b"--max-websocket-message-bytes",
                          b"--lifecycle-timeout", b"--factory", b"--max-connections",
                          b"--header-read-timeout"):
                self.assertIn(token, out)
            code, out, err = await self.result(["--version"], console=console)
            self.assertEqual((code, err), (0, b""))
            self.assertTrue(out.startswith(b"eggdrop "))

    async def test_invalid_options_do_not_import_application(self):
        cases = [
            (["fixture_app:asgi"], b"--interface"),
            (["fixture_app:asgi", "--interface", "asgi", "--host", "0.0.0.0"], b"loopback"),
            (["fixture_app:asgi", "--interface", "asgi", "--host", "::1%lo"], b"loopback"),
            (["fixture_app:asgi", "--interface", "asgi", "--port", "65536"], b"--port"),
            (["fixture_app:asgi", "--interface", "asgi", "--workers", "2"], b"--workers"),
            (["fixture_app:asgi", "--interface", "asgi-threaded", "--max-tasks", "1"], b"--workers"),
            (["fixture_app:wsgi", "--interface", "wsgi", "--factory"], b"--factory"),
            (["fixture_app:wsgi", "--interface", "wsgi", "--max-tasks", "2"], b"--max-tasks"),
            (["fixture_app:wsgi", "--interface", "wsgi", "--lifespan", "off"], b"lifespan"),
            (["fixture_app:apps.rsgi", "--interface", "rsgi", "--lifespan-timeout", "2"], b"lifespan"),
            (["fixture_app:asgi", "--interface", "asgi", "--lifecycle-timeout", "2"], b"lifecycle"),
            (["fixture_app:asgi", "--interface", "asgi", "--handler-timeout", "nan"], b"handler_timeout"),
            (["fixture_app:asgi", "--interface", "asgi", "--max-connections", "0"], b"max_connections"),
            (["fixture_app:", "--interface", "asgi"], b"MODULE:ATTRIBUTE"),
        ]
        for argv, diagnostic in cases:
            with self.subTest(argv=argv):
                code, out, err = await self.result(argv)
                self.assertEqual((code, out), (2, b""))
                self.assertIn(diagnostic, err)
                self.assertNotIn(b"Traceback", err)
        self.assertFalse(self.events.exists())

    async def test_proxy_cli_configuration_before_import_and_real_backend(self):
        token = "12" * 32
        base = ["fixture_app:asgi", "--interface", "asgi", "--port", "0"]
        invalid = [
            ["--proxy-peer", "127.0.0.1"],
            ["--proxy-token-env", "EGGDROP_TEST_PROXY_TOKEN"],
            ["--proxy-peer", "127.0.0.1", "--proxy-token-env", "EGGDROP_TEST_PROXY_MISSING"],
            ["--proxy-peer", "0.0.0.0", "--proxy-token-env", "EGGDROP_TEST_PROXY_TOKEN"],
        ]
        self.env["EGGDROP_TEST_PROXY_TOKEN"] = token
        self.env.pop("EGGDROP_TEST_PROXY_MISSING", None)
        for flags in invalid:
            code, out, err = await self.result(base + flags)
            self.assertEqual((code, out), (2, b""))
            self.assertNotIn(token.encode(), err)
        self.assertFalse(self.events.exists())

        config = self.directory / "proxy.toml"
        config.write_text('[server]\ntarget = "fixture_app:asgi"\ninterface = "asgi"\n'
                          'port = 0\nproxy_peer = "127.0.0.1"\n'
                          'proxy_token_env = "EGGDROP_TEST_PROXY_TOKEN"\n',
                          encoding="utf-8")
        async with self.child(["--config", str(config)]) as process:
            address = await self.ready(process, "asgi")
            self.assertEqual(decode(await request(address, GET))[0], 403)
            headers = (b"X-EggDrop-Proxy-Token: " + token.encode() +
                       b"\r\nX-Forwarded-For: 192.0.2.1\r\nX-Forwarded-Proto: https"
                       b"\r\nX-EggDrop-Client-Port: 1234\r\n\r\n")
            wire = GET[:-2] + headers
            status, payload = decode(await request(address, wire))
            self.assertEqual(status, 200)
            self.assert_gil(payload, "asgi")
            self.stop(process)
            out, err = await asyncio.wait_for(process.communicate(), 12)
            self.assertEqual(process.returncode, 0)
            self.assertNotIn(token.encode(), out + err)

    async def test_toml_config_all_adapters_and_cli_overrides(self):
        config = self.directory / "eggdrop.toml"
        cases = (
            ("asgi", "asgi", 'lifespan = "on"\nmax_tasks = 2', [], "asgi"),
            ("asgi-threaded", "asgi_factory",
             'factory = true\nworkers = 2\nmax_tasks = 2\nlifespan = "on"', [], "asgi"),
            ("wsgi", "wsgi", "workers = 2", [], "wsgi"),
            ("rsgi", "apps.rsgi", "factory = true\nworkers = 1\nmax_tasks = 2",
             ["--no-factory"], "rsgi"),
        )
        for interface, target, settings, flags, expected in cases:
            with self.subTest(interface=interface):
                config.write_text(
                    f'[server]\ntarget = "fixture_app:{target}"\n'
                    f'interface = "{interface}"\nport = 0\n{settings}\n'
                    '[limits]\nmax_request_body_bytes = 1024\nmax_connections = 4\n',
                    encoding="utf-8",
                )
                argv = ["--config", str(config), "--max-request-body-bytes", "256", *flags]
                async with self.child(argv, console=interface in ("wsgi", "rsgi")) as p:
                    address = await self.ready(p, interface)
                    status, body = decode(await request(address, GET))
                    self.assertEqual(status, 200)
                    self.assert_gil(body, expected)
                    self.assertEqual(decode(await request(address, POST_EXCESS))[0], 413)
                    self.assertEqual(decode(await request(address, GET))[0], 200)
                    self.stop(p)
                    _, err = await asyncio.wait_for(p.communicate(), 12)
                    self.assertEqual((p.returncode, err), (0, b""))

    async def test_toml_invalid_config_does_not_import_application(self):
        config = self.directory / "invalid.toml"
        base = '[server]\ntarget = "fixture_app:asgi"\ninterface = "asgi"\n'
        cases = (
            (base + "unknown = 1\n", b"unknown configuration key"),
            (base + 'host = "0.0.0.0"\n', b"loopback"),
            (base + "port = true\n", b"invalid type"),
            (base + "ready_json = 1\n", b"invalid type"),
            (base + "port = 65536\n", b"--port"),
            (base + 'interface = "wsgi"\n', b"UTF-8 TOML"),
            (base + 'lifespan = "invalid"\n', b"--lifespan"),
            (base + '[limits]\nmax_connections = false\n', b"invalid type"),
            (base + '[limits]\nhandler_timeout = nan\n', b"handler_timeout"),
            (base + '[extra]\nvalue = 1\n', b"only [server] and [limits]"),
            ("# " + "x" * 65536, b"exceeds 64 KiB"),
        )
        for content, expected in cases:
            with self.subTest(expected=expected):
                config.write_text(content, encoding="utf-8")
                code, out, err = await self.result(["--config", str(config)])
                self.assertEqual((code, out), (2, b""))
                self.assertIn(expected, err)
                self.assertNotIn(b"Traceback", err)
        config.unlink()
        code, out, err = await self.result(["--config", str(config)])
        self.assertEqual((code, out), (2, b""))
        self.assertIn(b"cannot read configuration", err)
        self.assertFalse(self.events.exists())

    async def test_json_readiness_all_adapters_once_after_startup(self):
        config = self.directory / "eggdrop.toml"
        cases = (
            ("asgi", "asgi", 'lifespan = "on"', "asgi", True),
            ("asgi-threaded", "asgi_factory",
             'factory = true\nworkers = 2\nlifespan = "on"', "asgi", False),
            ("wsgi", "wsgi", "workers = 2", "wsgi", True),
            ("rsgi", "apps.rsgi", "workers = 1", "rsgi", True),
        )
        for interface, target, settings, expected, configured in cases:
            with self.subTest(interface=interface):
                config.write_text(
                    f'[server]\ntarget = "fixture_app:{target}"\n'
                    f'interface = "{interface}"\nport = 0\n{settings}\n'
                    f'ready_json = {str(configured).lower()}\n',
                    encoding="utf-8",
                )
                argv = ["--config", str(config)]
                if not configured:
                    argv.append("--ready-json")
                async with self.child(argv, console=interface in ("wsgi", "rsgi")) as p:
                    address = await self.ready_json(p)
                    status, body = decode(await request(address, GET))
                    self.assertEqual(status, 200)
                    self.assert_gil(body, expected)
                    self.stop(p)
                    out, err = await asyncio.wait_for(p.communicate(), 12)
                    self.assertEqual((p.returncode, err), (0, b""))
                    self.assertNotIn(b"eggdrop.ready", out)

    async def test_json_readiness_override_retains_human_default(self):
        config = self.directory / "eggdrop.toml"
        config.write_text(
            '[server]\ntarget = "fixture_app:asgi"\ninterface = "asgi"\n'
            'port = 0\nlifespan = "on"\nready_json = true\n',
            encoding="utf-8",
        )
        async with self.child(["--config", str(config), "--no-ready-json"]) as p:
            address = await self.ready(p, "asgi")
            self.assertEqual(decode(await request(address, GET))[0], 200)
            self.stop(p)
            out, err = await asyncio.wait_for(p.communicate(), 12)
            self.assertEqual((p.returncode, err), (0, b""))
            self.assertNotIn(b"eggdrop.ready", out)

    async def test_json_readiness_is_absent_on_invalid_failed_or_cancelled_start(self):
        code, out, err = await self.result(
            ["fixture_app:asgi", "--interface", "asgi", "--port", "65536", "--ready-json"]
        )
        self.assertEqual((code, out), (2, b""))
        self.assertIn(b"--port", err)
        self.assertFalse(self.events.exists())
        code, out, err = await self.result(
            ["fixture_app:start_failure", "--interface", "asgi",
             "--lifespan", "on", "--port", "0", "--ready-json"]
        )
        self.assertEqual((code, out), (1, b""))
        self.assertIn(b"startup failed", err)
        argv = ["fixture_app:delayed_start", "--interface", "asgi", "--port", "0",
                "--lifespan", "on", "--lifespan-timeout", "10", "--ready-json"]
        async with self.child(argv) as p:
            await self.wait_event("startup-wait")
            self.stop(p)
            out, err = await asyncio.wait_for(p.communicate(), 8)
            self.assertEqual((p.returncode, out, err), (0, b"", b""))
        self.assertIn("startup-cancelled", self.read_events())

    async def test_import_errors_and_failed_start_return_nonzero(self):
        for target in ("missing_fixture:app", "fixture_app:absent"):
            code, out, err = await self.result([target, "--interface", "asgi", "--port", "0"])
            self.assertEqual((code, out), (1, b""))
            self.assertIn(b"cannot load application", err)
        code, out, err = await self.result(
            ["fixture_app:start_failure", "--interface", "asgi", "--lifespan", "on", "--port", "0"]
        )
        self.assertEqual((code, out), (1, b""))
        self.assertIn(b"fixture startup failure", err)
        self.assertNotIn(b"listening", out)

    async def test_all_adapters_real_server_and_gil(self):
        cases = [
            ("asgi", "fixture_app:asgi", ["--lifespan", "on", "--max-tasks", "2"], "asgi",
             {"asgi-start": 1, "asgi-stop": 1}, False),
            ("asgi-threaded", "fixture_app:asgi_factory",
             ["--factory", "--workers", "2", "--max-tasks", "2", "--lifespan", "on"], "asgi",
             {"asgi-factory": 2, "asgi-start": 2, "asgi-stop": 2}, True),
            ("rsgi", "fixture_app:rsgi_factory",
             ["--factory", "--workers", "2", "--max-tasks", "2", "--lifecycle-timeout", "2"], "rsgi",
             {"rsgi-factory": 2, "rsgi-start": 2, "rsgi-stop": 2}, False),
            ("rsgi", "fixture_app:apps.rsgi", ["--workers", "1"], "rsgi",
             {"rsgi-start": 1, "rsgi-stop": 1}, True),
            ("wsgi", "fixture_app:wsgi", ["--workers", "2"], "wsgi", {}, True),
        ]
        for interface, target, extra, expected, stamps, console in cases:
            with self.subTest(interface=interface, console=console):
                argv = [target, "--interface", interface, "--port", "0",
                        "--max-connections", "4", "--max-request-body-bytes", "256",
                        "--max-request-header-fields", "16", "--max-request-header-bytes", "2048",
                        "--max-buffered-response-bytes", "256", "--max-response-header-fields", "8",
                        "--max-response-header-bytes", "1024", "--max-websocket-message-bytes", "256",
                        "--header-read-timeout", "3", "--body-read-timeout", "3",
                        "--handler-timeout", "3", "--response-write-timeout", "3", *extra]
                async with self.child(argv, console=console) as p:
                    address = await self.ready(p, interface)
                    status, body = decode(await request(address, GET))
                    self.assertEqual(status, 200)
                    self.assert_gil(body, expected)
                    self.assertEqual(decode(await request(address, POST_EXCESS))[0], 413)
                    self.assertEqual(decode(await request(address, GET))[0], 200)
                    self.stop(p, interrupt=interface in ("asgi", "wsgi"))
                    out, err = await asyncio.wait_for(p.communicate(), 12)
                    self.assertEqual((p.returncode, err), (0, b""))
                    self.assertNotIn(b"listening", out)
                events = self.read_events()
                for event, expected_count in stamps.items():
                    self.assertEqual(events.count(event), expected_count, events)

    async def test_signal_while_starting_cancels_without_readiness(self):
        argv = ["fixture_app:delayed_start", "--interface", "asgi", "--port", "0",
                "--lifespan", "on", "--lifespan-timeout", "10"]
        async with self.child(argv) as p:
            await self.wait_event("startup-wait")
            self.stop(p)
            out, err = await asyncio.wait_for(p.communicate(), 8)
            self.assertEqual((p.returncode, out, err), (0, b"", b""))
        self.assertIn("startup-cancelled", self.read_events())

    async def test_shutdown_failure_propagates_nonzero(self):
        argv = ["fixture_app:stop_failure", "--interface", "asgi", "--port", "0", "--lifespan", "on"]
        async with self.child(argv) as p:
            address = await self.ready(p, "asgi")
            self.assertEqual(decode(await request(address, GET))[0], 200)
            self.stop(p)
            _, err = await asyncio.wait_for(p.communicate(), 10)
            self.assertEqual(p.returncode, 1)
            self.assertIn(b"shutdown failed", err)
            self.assertIn(b"fixture shutdown failure", err)

    async def test_unexpected_lifespan_exit_stops_listener_and_surfaces_failure(self):
        argv = ["fixture_app:unexpected_lifespan_exit", "--interface", "asgi", "--port", "0",
                "--lifespan", "on"]
        async with self.child(argv) as p:
            address = await self.ready(p, "asgi")
            self.assertEqual(decode(await request(address, GET))[0], 200)
            _, err = await asyncio.wait_for(p.communicate(), 10)
            self.assertEqual(p.returncode, 1)
            self.assertRegex(err, rb"shutdown failed|server shut down unexpectedly")

    async def test_unexpected_worker_loop_stop_drains_listener_and_reports_failure(self):
        argv = ["fixture_app:unexpected_worker_stop", "--interface", "asgi-threaded",
                "--port", "0", "--workers", "2", "--max-tasks", "2", "--lifespan", "on"]
        async with self.child(argv) as p:
            address = await self.ready(p, "asgi-threaded")
            status, data = decode(await request(address, GET))
            self.assertEqual(status, 200)
            self.assert_gil(data, "asgi")
            try:
                await request(address, GET.replace(b"/ ", b"/stop-worker "))
            except OSError:
                pass
            await self.wait_event("worker-stop")
            _, err = await asyncio.wait_for(p.communicate(), 6)
            self.assertEqual(p.returncode, 1)
            self.assertIn(b"worker event loop stopped unexpectedly", err)
            with self.assertRaises(OSError):
                await asyncio.open_connection(*address)
            events = self.read_events()
            requests = [e.split(":")[1] for e in events if e.startswith("request-thread:")]
            stopped = [e.split(":")[1] for e in events if e.startswith("asgi-stop-thread:")]
            self.assertEqual(len(set(requests)), 2)
            self.assertCountEqual(stopped, requests)

    async def test_active_requests_cancel_and_cooperative_cleanup_on_signal_all_adapters(self):
        cases = (
            ("asgi", "fixture_app:asgi", ["--lifespan", "on", "--max-tasks", "2"], "asgi", "asgi-stop"),
            ("asgi-threaded", "fixture_app:asgi_factory",
             ["--factory", "--lifespan", "on", "--workers", "2", "--max-tasks", "2"],
             "asgi", "asgi-stop"),
            ("rsgi", "fixture_app:rsgi_factory", ["--factory", "--workers", "2", "--max-tasks", "2"],
             "rsgi", "rsgi-stop"),
            ("wsgi", "fixture_app:wsgi", ["--workers", "2"], "wsgi", None),
        )
        for interface, target, extra, expected, stop_event in cases:
            with self.subTest(interface=interface):
                argv = [target, "--interface", interface, "--port", "0", "--ready-json", *extra]
                async with self.child(argv, console=interface in ("wsgi", "rsgi")) as p:
                    address = await self.ready_json(p)
                    status, body = decode(await request(address, GET))
                    self.assertEqual(status, 200)
                    self.assert_gil(body, expected)
                    jobs = [asyncio.create_task(request(
                        address, GET.replace(b"/ ", b"/drain "))) for _ in range(2)]
                    try:
                        async with asyncio.timeout(3):
                            while self.read_events().count("drain-enter") < 2:
                                await asyncio.sleep(0.01)
                        self.assertTrue(all(not job.done() for job in jobs))
                        self.stop(p, interrupt=interface in ("asgi", "wsgi"))
                        refused = False
                        deadline = asyncio.get_running_loop().time() + 0.75
                        while asyncio.get_running_loop().time() < deadline:
                            try:
                                _, writer = await asyncio.wait_for(
                                    asyncio.open_connection(*address), 0.1)
                            except OSError:
                                refused = True
                                break
                            except TimeoutError:
                                continue
                            writer.close()
                            try:
                                await writer.wait_closed()
                            except OSError:
                                pass
                            await asyncio.sleep(0.01)
                        print(f"{interface}: TCP refused before cooperative release={refused}")
                        replies = await asyncio.wait_for(
                            asyncio.gather(*jobs, return_exceptions=True), 3)
                        for wire in replies:
                            if isinstance(wire, (ConnectionResetError, BrokenPipeError)):
                                print(f"{interface}: uncommitted request reset during shutdown")
                            elif wire == b"":
                                print(f"{interface}: uncommitted request closed during shutdown")
                            else:
                                self.assertIsInstance(wire, bytes)
                                status, _ = decode(wire)
                                self.assertIn(status, (500, 503))
                                print(f"{interface}: uncommitted request ended with HTTP {status}")
                        self.release.touch()
                        out, err = await asyncio.wait_for(p.communicate(), 12)
                        self.assertEqual((p.returncode, err), (0, b""))
                        self.assertNotIn(b"eggdrop.ready", out)
                        with self.assertRaises(OSError):
                            await asyncio.wait_for(asyncio.open_connection(*address), 1)
                    finally:
                        self.release.touch()
                        for job in jobs:
                            if not job.done():
                                job.cancel()
                        await asyncio.gather(*jobs, return_exceptions=True)
                events = self.read_events()
                self.assertEqual(events.count("drain-return"), 2, events)
                if stop_event:
                    for index, event in enumerate(events):
                        if event.startswith("drain-return-thread:"):
                            owner = event.split(":", 1)[1]
                            stop_index = events.index(f"{stop_event}-thread:{owner}")
                            self.assertLess(index, stop_index, events)

    async def test_opt_in_graceful_signal_all_adapters(self):
        cases = (
            ("asgi", "fixture_app:asgi", ["--lifespan", "on", "--max-tasks", "2"], "asgi"),
            ("asgi-threaded", "fixture_app:asgi_factory",
             ["--factory", "--lifespan", "on", "--workers", "2", "--max-tasks", "2"], "asgi"),
            ("rsgi", "fixture_app:rsgi_factory",
             ["--factory", "--workers", "2", "--max-tasks", "2"], "rsgi"),
            ("wsgi", "fixture_app:wsgi", ["--workers", "2"], "wsgi"),
        )
        for interface, target, extra, expected in cases:
            with self.subTest(interface=interface):
                argv = [target, "--interface", interface, "--port", "0",
                        "--ready-json", "--graceful-shutdown-timeout", "5", *extra]
                async with self.child(argv) as p:
                    address = await self.ready_json(p)
                    held = asyncio.create_task(request(address, GET.replace(b"/ ", b"/drain ")))
                    try:
                        await self.wait_event("drain-enter")
                        self.stop(p, interrupt=interface in ("asgi", "wsgi"))
                        async with asyncio.timeout(3):
                            while decode(await request(address, GET))[0] != 503:
                                self.assertFalse(held.done())
                                await asyncio.sleep(0.02)
                        self.assertFalse(held.done())
                        self.release.touch()
                        status, body = decode(await asyncio.wait_for(held, 3))
                        self.assertEqual(status, 200)
                        self.assert_gil(body, expected)
                        _, err = await asyncio.wait_for(p.communicate(), 12)
                        self.assertEqual((p.returncode, err), (0, b""))
                        self.assertIn("drain-return", self.read_events())
                    finally:
                        self.release.touch()
                        await asyncio.gather(held, return_exceptions=True)

    async def test_grace_config_validation_before_import(self):
        for value in ("-1", "61", "nan", "inf"):
            with self.subTest(value=value):
                code, _, err = await self.result([
                    "fixture_app:asgi", "--interface", "asgi",
                    "--graceful-shutdown-timeout", value,
                ])
                self.assertEqual(code, 2)
                self.assertIn(b"graceful_shutdown_timeout", err)
                self.assertFalse(self.events.exists())

    async def test_noncooperative_wsgi_reports_failure_before_worker_can_exit(self):
        argv = ["fixture_app:uncooperative_wsgi", "--interface", "wsgi", "--port", "0",
                "--workers", "1"]
        async with self.child(argv) as p:
            address = await self.ready(p, "wsgi")
            request_task = asyncio.create_task(request(address, GET.replace(b"/ ", b"/hold ")))
            try:
                await self.wait_event("worker-wait")
                self.stop(p)
                async with asyncio.timeout(12):
                    while line := await p.stderr.readline():
                        if b"shutdown failed; application work may still be running" in line:
                            break
                    else:
                        self.fail("shutdown failure was not reported")
                self.assertNotIn("worker-return", self.read_events())
                self.assertIsNone(p.returncode)
                self.release.touch()
                _, _ = await asyncio.wait_for(p.communicate(), 10)
                self.assertEqual(p.returncode, 1)
                self.assertIn("worker-return", self.read_events())
            finally:
                self.release.touch()
                request_task.cancel()
                await asyncio.gather(request_task, return_exceptions=True)

    async def test_native_finished_status(self):
        native = _native.start_native(lambda *_: None, "127.0.0.1", 0, 1)
        try:
            self.assertFalse(native.finished)
        finally:
            await asyncio.to_thread(native.shutdown)
        self.assertTrue(native.finished)

    async def test_runnable_cli_examples(self):
        examples = self.directory / "examples"
        examples.mkdir()
        shutil.copyfile(Path(__file__).resolve().parents[1] / "examples" / "cli_apps.py",
                        examples / "cli_apps.py")
        for interface, target, extra, body in (
            ("asgi", "asgi", ["--lifespan", "off"], b"hello from ASGI\n"),
            ("asgi-threaded", "asgi_factory", ["--factory", "--lifespan", "off"], b"hello from ASGI\n"),
            ("wsgi", "wsgi", [], b"hello from WSGI\n"),
            ("rsgi", "rsgi", [], b"hello from RSGI\n"),
        ):
            with self.subTest(interface=interface):
                async with self.child([f"examples.cli_apps:{target}", "--interface", interface,
                                       "--port", "0", *extra]) as p:
                    address = await self.ready(p, interface)
                    self.assertEqual(decode(await request(address, GET)), (200, body))
                    if os.name != "nt":
                        self.stop(p)
                        _, err = await asyncio.wait_for(p.communicate(), 10)
                        self.assertEqual((p.returncode, err), (0, b""))

    async def test_runnable_toml_example(self):
        examples = self.directory / "examples"
        examples.mkdir()
        source = Path(__file__).resolve().parents[1] / "examples"
        shutil.copyfile(source / "cli_apps.py", examples / "cli_apps.py")
        shutil.copyfile(source / "eggdrop.toml", examples / "eggdrop.toml")
        async with self.child(["--config", "examples/eggdrop.toml"]) as p:
            address = await self.ready(p, "asgi")
            self.assertEqual(decode(await request(address, GET)), (200, b"hello from ASGI\n"))
            if os.name != "nt":
                self.stop(p)
                _, err = await asyncio.wait_for(p.communicate(), 10)
                self.assertEqual((p.returncode, err), (0, b""))
