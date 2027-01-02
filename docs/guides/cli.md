# Command-line server

After installing the wheel, invoke either `eggdrop` or `python -m eggdrop`
with an import target and an explicit interface. The entry point starts
one foreground process and one numeric loopback listener. It does not
change application code or start another process supervisor.

From the repository root, these dependency-free examples are runnable:

```sh
eggdrop examples.cli_apps:asgi --interface asgi --lifespan off
eggdrop examples.cli_apps:asgi_factory --interface asgi-threaded --factory --workers 2 --lifespan off
eggdrop examples.cli_apps:wsgi --interface wsgi --workers 8
eggdrop examples.cli_apps:rsgi --interface rsgi --workers 1
```

Run one command at a time or choose different ports. Open
<http://127.0.0.1:8000/>. The module can be imported from the working
directory or the normal Python import path; the attribute can be dotted
(e.g. `myapp:container.application`). The server prints its URL only
after startup succeeds. `--port 0` asks the OS to select a port, reported
in that readiness line. `--host` accepts numeric loopback addresses
such as `127.0.0.1` or `::1`, not public interfaces.

## Choose the interface

| Interface | Callable | Workers |
|---|---|---|
| `asgi` | ASGI 3 application | one event loop |
| `asgi-threaded` | ASGI 3 application or factory | 2 by default |
| `wsgi` | WSGI application | 8 blocking threads by default |
| `rsgi` | RSGI 1.6 callable/object or factory | 1 by default |

`--factory` is supported for threaded ASGI and RSGI; the synchronous
zero-argument factory executes on each worker's own loop thread. For
single-loop ASGI and WSGI, expose an initialized application callable.
No automatic guessing of interface or factory is performed.

`--max-tasks` controls shared application admission for ASGI/RSGI
(default 16, range 1–256). Threaded ASGI and RSGI workers are limited to
1–32 and at most `--max-tasks`; WSGI uses `--workers` for its admission
limit (1–32). ASGI lifespan options are `--lifespan auto|on|off` and
`--lifespan-timeout SECONDS`. RSGI uses `--lifecycle-timeout SECONDS`;
WSGI does not implement either lifecycle protocol. CLI lifecycle
timeouts are finite 0.05–60 seconds, with default 10.

## Configuration file

Use a UTF-8 TOML file to keep repeated deployment settings together:

```toml
[server]
target = "examples.cli_apps:asgi"
interface = "asgi"
host = "127.0.0.1"
port = 0
lifespan = "off"
max_tasks = 8

[limits]
max_connections = 32
max_request_body_bytes = 262144
handler_timeout = 5.0
```

Run from the repository root with the [included configuration](../../examples/eggdrop.toml):

```sh
eggdrop --config examples/eggdrop.toml
eggdrop --config examples/eggdrop.toml --port 8001
```

The optional file is at most 64 KiB. It accepts only the `[server]` and
`[limits]` tables. Server keys are `target`, `interface`, `factory`,
`host`, `port`, `workers`, `max_tasks`, `lifespan`,
`lifespan_timeout`, `lifecycle_timeout`, `graceful_shutdown_timeout`, `proxy_peer`, `proxy_token_env` and `ready_json`. Limits use the same names
as the Python API. Unknown keys, invalid types and malformed files are
errors. Explicit command-line arguments override file values, including
`--no-factory` to disable a configured factory. Omitted settings retain
the normal defaults; there is no automatic discovery, environment
substitution or config reload, except that explicit `proxy_token_env` reads the named secret variable. The effective settings receive the same
interface, loopback and resource validation before import.

## Authenticated local reverse proxy

Use `--proxy-peer` and `--proxy-token-env` together (or the corresponding
TOML keys) to require authenticated forwarding metadata. The named environment
variable supplies the secret, never the CLI or TOML. See the
[reverse-proxy guide](reverse-proxy.md) for the single-hop contract.

## Resource configuration

Every field of the Python [Limits configuration](../reference/configuration.md#per-listener-resource-limits)
is available with its underscore-separated name written using hyphens.
For example:

```sh
eggdrop examples.cli_apps:asgi_factory --interface asgi-threaded --factory --lifespan off --workers 2 --max-tasks 8 --max-connections 32 --max-request-body-bytes 262144 --handler-timeout 5 --response-write-timeout 5
```

Omitting a limit preserves the existing server defaults. Options
incompatible with the chosen interface, out-of-range values, invalid
targets and non-loopback addresses are rejected before application import.
Run `eggdrop --help` for all flags and defaults, or `eggdrop --version`
for the installed package version.

## Machine-readable readiness

The human-readable listening line is the default. For a process manager
that consumes stdout, request one JSON readiness line instead:

```sh
eggdrop --config examples/eggdrop.toml --ready-json
```

For example, after the application has started and the listener is ready:

```json
{"event":"eggdrop.ready","version":1,"host":"127.0.0.1","port":53217}
```

The event name and integer version identify this readiness schema. Host and
port are the listener's actual address, including a port allocated by the OS
when configured as zero. IPv6 is an unbracketed address string (not a URL).
The line is flushed once, only after successful startup; invalid configuration,
failed startup and startup cancellation never emit it. Startup and shutdown
errors retain their existing stderr and exit-code behavior.

Set `ready_json = true` in `[server]` to enable this format persistently,
or override it with `--no-ready-json` to restore the human line.
Application output may also appear on stdout. The JSON event is a convention
for a trusted child process, not an authenticated health channel, a continuous
status stream, or process supervision; monitor process exit separately.

## Foreground lifecycle

Ctrl-C requests cooperative shutdown; on POSIX, SIGTERM does the same.
On Windows, Ctrl-C/Ctrl-Break delivered through an attached console
request shutdown; terminating a process through the operating system
does not guarantee graceful cleanup. A stop during application startup
cancels startup without announcing readiness. During shutdown, native
connection/application ownership and lifecycle cleanup obey the existing
server's bounds. A stop is not a guarantee that in-flight HTTP responses
will finish successfully: an uncommitted request can be canceled and its
connection closed or ended with an error. Application cleanup still owns
its slot until the application returns, before that worker's lifecycle
shutdown completes.

To opt into a bounded pre-cancellation application drain, run:

```sh
eggdrop --config examples/eggdrop.toml --graceful-shutdown-timeout 5
````

The same finite 0–60 second setting is available as
`graceful_shutdown_timeout = 5` in `[server]`. The default is 0. While draining,
new application work is refused (HTTP 503) but the loopback listener can still
accept sockets. Previously admitted HTTP and WebSocket work may finish within
the grace, subject to the normal deadlines; native cancellation and the separate
cleanup budgets take over when the grace expires. It does not guarantee that
all bytes reached the peer or force-stop an uncooperative application.

An orderly stop returns exit code 0. Invalid command-line configuration
returns 2; import, startup, unexpected runtime shutdown or cleanup errors
return 1. Shutdown failures are reported immediately on standard error,
including when Python work still holds its slot. A Python thread or
coroutine which refuses to exit is not force-killed: the process can
remain alive until it returns, even after a bounded shutdown error is
reported. A second interrupt does not bypass those cleanup rules.
Use an external process manager for restart or force-stop policies.

## Supervise the foreground process

On Linux, use the example [systemd service](../../examples/eggdrop.service)
for a private, loopback-only backend. Create an unprivileged service account,
install EggDrop and your app into its virtual environment, and adapt the user,
group, working directory, executable and TOML paths for your installation.
Keep configuration and secrets private. Use a fixed loopback port if a separate
[local reverse proxy](reverse-proxy.md) needs a stable backend address.

After reviewing the adapted unit on the target host, an administrator can
install it as `/etc/systemd/system/eggdrop.service` and run:

```sh
sudo systemd-analyze verify /etc/systemd/system/eggdrop.service
sudo systemctl daemon-reload
sudo systemctl enable --now eggdrop.service
sudo journalctl -u eggdrop.service -f
```

The example sends SIGTERM for cooperative shutdown and allows 30 seconds for
exit before systemd escalates to SIGKILL for remaining processes in the unit's
control group. Adjust that outer deadline for your app's grace and lifecycle
budgets; forced termination can interrupt in-flight work or application
cleanup. The manager restarts failed exits with a delay and start-rate limit,
but does not restart argument/configuration exit code 2 or an intentional
stop. See [systemd.service](https://www.freedesktop.org/software/systemd/man/latest/systemd.service.html)
and [systemd.kill](https://www.freedesktop.org/software/systemd/man/latest/systemd.kill.html).

`Type=exec` confirms that the executable was launched, **not** that startup
or application health has succeeded. Use the JSON readiness line for startup
coordination, and independently probe an application-defined HTTP health
endpoint from within the private listener's network namespace, respecting
any proxy authentication policy. Keep health endpoints private. A successful
old readiness event or a reachable socket is not ongoing health. Configure
monitoring or the orchestrator to remove unhealthy instances from routing and
restart stuck processes; restart-on-exit alone cannot detect a hung app.

The same process boundary applies on other platforms:

- Linux containers: run EggDrop directly using exec-form `ENTRYPOINT`, set
  a finite [container stop timeout](https://docs.docker.com/reference/cli/docker/container/stop/),
  and keep the reverse proxy in the same private network namespace if needed.
  Publishing a port does not make a container's loopback listener reachable
  from another namespace. Configure restart and health policies separately.
- macOS: a [launchd job](https://developer.apple.com/library/archive/documentation/MacOSX/Conceptual/BPSystemStartup/Chapters/CreatingLaunchdJobs.html)
  can manage the foreground executable with explicit `ProgramArguments`,
  restart policy and a finite stop timeout (`ExitTimeOut` in `launchd.plist`).
- Windows: use a process supervisor that can deliver the console CTRL-Break
  event for cooperative stop and forcibly terminate its owned process tree
  after a deadline. EggDrop is not itself a Windows service.

These are supervisor configurations, not EggDrop's own process-management
features. They do not add public exposure, TLS, HTTP/2, HTTP/3, in-process
worker replacement or application hot reload. See
[limits and unsupported behavior](../reference/limits.md).
