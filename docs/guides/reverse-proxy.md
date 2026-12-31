# Run behind a single local reverse proxy

EggDrop currently listens only on numeric loopback IPs and runs HTTP/1.1.
Use a separate reverse proxy for the external protocol boundary. This guide
describes the supported authenticated backend contract; it is not a public
deployment or external TLS/HTTP/2/HTTP/3 qualification.

By default EggDrop derives client address and scheme from the transport,
not forwarding headers. The reserved `X-EggDrop-Proxy-Token` header is
never passed to the application, even if proxy mode is disabled. Other
headers retain their existing raw semantics in direct mode; do not enable
application middleware that independently trusts forwarding headers.

## Enable authenticated forwarding

Generate a new secret with `python -c "import secrets; print(secrets.token_hex(32))"`
and provision it privately to both the trusted proxy and EggDrop. Set the
environment variable named `EGGDROP_PROXY_TOKEN` in the EggDrop process
environment through your deployment secret manager.

```toml
[server]
target = "examples.cli_apps:asgi"
interface = "asgi"
lifespan = "off"
host = "127.0.0.1"
port = 8000
proxy_peer = "127.0.0.1"
proxy_token_env = "EGGDROP_PROXY_TOKEN"
```

From the repository root, after installing the wheel:

```sh
eggdrop --config examples/eggdrop-proxy.toml
```

Or set `--proxy-peer 127.0.0.1 --proxy-token-env EGGDROP_PROXY_TOKEN` on the CLI.
Both options must be present; the token is never placed in command-line
arguments or TOML. Missing or invalid settings fail before app import.
The Python equivalent is `ProxyPolicy("127.0.0.1", os.environ["EGGDROP_PROXY_TOKEN"])`
passed as `proxy_policy=` to any of the four server classes.

Each backend request must originate from the configured exact loopback
peer and contain one of each header below, overwritten by the proxy:

| Header | Value |
|---|---|
| `X-EggDrop-Proxy-Token` | 64 lowercase hexadecimal characters (32 random bytes) |
| `X-Forwarded-For` | one numeric client IPv4 or IPv6 address, no brackets or scope identifier |
| `X-Forwarded-Proto` | `http` or `https` |
| `X-EggDrop-Client-Port` | decimal client source port, 1–65535 |

No list, chain, append or last-value-wins behavior is supported. Wrong
peer, missing/incorrect/duplicate token are refused with 403; ambiguous
or malformed metadata is refused with 400 before an application is
scheduled. Underscore aliases of these fields are not accepted.
All recognized forwarding metadata and reserved proxy headers are removed
from application headers. ASGI uses the authenticated client tuple and
http/https (ws/wss for WebSockets); RSGI uses the corresponding
host:port and http/https; WSGI uses REMOTE_ADDR, REMOTE_PORT and
wsgi.url_scheme. The backend server address and ordinary Host header
remain unchanged. Configure and validate Host at the proxy/application;
there is no forwarded authority or path-prefix rewriting. Do not enable
a second forwarding-header middleware.

The token authenticates the configured local hop, not an end user. This
requires a trusted OS host and a private backend listener. A process
that obtains the bearer token and can connect from that loopback address
can impersonate the proxy. Do not expose the backend port, forward the
token to external clients, place it in access/error logs, or reuse it
across services. Restrict deployment secret files to the service
accounts, do not use a command-line token, and restart both services
when rotating it. The backend hop is HTTP on loopback; it is not protected
against a privileged local observer.

## Example frontend configuration

The following nginx-style example is for a local HTTP rehearsal. Replace
the protected include with a service-specific file (never commit the
generated file) containing one directive:

```nginx
proxy_set_header X-EggDrop-Proxy-Token <GENERATED_PRIVATE_TOKEN>;
```

Use this location in an existing nginx HTTP configuration:

```nginx
map $http_upgrade $eggdrop_connection {
    default upgrade;
    '' close;
}

server {
    listen 127.0.0.1:8080;
    server_name localhost;
    underscores_in_headers off;
    ignore_invalid_headers on;
    client_max_body_size 1m;
    location / {
        proxy_pass http://127.0.0.1:8000;
        proxy_http_version 1.1;
        proxy_set_header Host localhost;
        proxy_set_header Upgrade $http_upgrade;
        proxy_set_header Connection $eggdrop_connection;
        proxy_set_header Forwarded "";
        proxy_set_header X-Real-IP "";
        proxy_set_header X-Forwarded-Host "";
        proxy_set_header X-Forwarded-Port "";
        proxy_set_header X-Forwarded-Prefix "";
        proxy_set_header X-Forwarded-For $remote_addr;
        proxy_set_header X-Forwarded-Proto $scheme;
        proxy_set_header X-EggDrop-Client-Port $remote_port;
        include /path/to/private/eggdrop-proxy-token.conf;
        proxy_buffering off;
        proxy_request_buffering off;
        proxy_connect_timeout 5s;
        proxy_read_timeout 60s;
        proxy_send_timeout 60s;
    }
}
```

Do not use `$proxy_add_x_forwarded_for`: this contract deliberately
supports only a single trusted hop. The proxy must overwrite, not append,
all four metadata fields, reject conflicting client header aliases and
avoid exposing its private token. Do not configure the proxy to trust
external forwarding headers unless that boundary is separately designed
and qualified. The example assumes the proxy is directly connected to
its clients. See [resource limits](../reference/limits.md) and configure
proxy connections, rate/body limits and deadlines independently; proxy
acceptance does not bypass EggDrop admission or cleanup bounds.

The installed-wheel qualification uses actual local TCP proxy fixtures
and direct negative requests for all four adapters. The nginx example
is a configuration illustration, not an independently tested nginx or
public exposure claim.
