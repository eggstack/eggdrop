"""Authenticated single-hop reverse-proxy metadata for loopback listeners."""
from dataclasses import dataclass, field
import contextlib
import hmac
import ipaddress
import re

_TOKEN = b"x-eggdrop-proxy-token"
_FOR = b"x-forwarded-for"
_PROTO = b"x-forwarded-proto"
_PORT = b"x-eggdrop-client-port"
_REQUIRED = (_TOKEN, _FOR, _PROTO, _PORT)
_HEX = re.compile(r"[0-9a-f]{64}")


@dataclass(frozen=True, slots=True)
class ProxyPolicy:
    """Trust one numeric loopback proxy presenting a 256-bit hex token."""

    peer: str
    token: str = field(repr=False)

    def __post_init__(self):
        try:
            if type(self.peer) is not str or "%" in self.peer:
                raise ValueError
            ip = ipaddress.ip_address(self.peer)
            if not ip.is_loopback:
                raise ValueError
        except ValueError:
            raise ValueError("proxy peer must be a numeric loopback IP") from None
        if type(self.token) is not str or _HEX.fullmatch(self.token) is None:
            raise ValueError("proxy token must be 64 lowercase hexadecimal characters")
        object.__setattr__(self, "peer", str(ip))

    def _prepare(self, raw):
        client = raw["client"]
        if client is None or client[0] != self.peer:
            return 403, None
        values = {name: [] for name in _REQUIRED}
        filtered = []
        for name, value in raw["headers"]:
            normalized = name.lower().replace(b"_", b"-")
            if normalized in values:
                if name != normalized:
                    return 400, None
                values[normalized].append(value)
            elif (normalized.startswith((b"x-forwarded-", b"x-eggdrop-", b"x-original-"))
                  or normalized in (b"forwarded", b"x-real-ip")):
                continue
            else:
                filtered.append((name, value))
        tokens = values[_TOKEN]
        if (len(tokens) != 1 or len(tokens[0]) != 64
                or not hmac.compare_digest(tokens[0], self.token.encode("ascii"))):
            return 403, None
        if any(len(values[name]) != 1 for name in (_FOR, _PROTO, _PORT)):
            return 400, None
        address, proto, port = (values[name][0] for name in (_FOR, _PROTO, _PORT))
        try:
            if not 1 <= len(address) <= 45 or b"%" in address:
                raise ValueError
            ip = str(ipaddress.ip_address(address.decode("ascii")))
            if proto not in (b"http", b"https"):
                raise ValueError
            if not 1 <= len(port) <= 5 or not port.isdigit() or not 1 <= int(port) <= 65535:
                raise ValueError
        except (ValueError, UnicodeError):
            return 400, None
        scheme = proto.decode("ascii")
        if raw.get("type") == "websocket":
            scheme = "wss" if scheme == "https" else "ws"
        return 200, dict(raw, client=(ip, int(port)), scheme=scheme, headers=filtered)

    def _wrap(self, dispatch):
        def guarded(raw, responder):
            status, scope = self._prepare(raw)
            if scope is not None:
                return dispatch(scope, responder)
            try:
                with contextlib.suppress(RuntimeError):
                    if raw.get("type") == "websocket":
                        responder.deny_status(status)
                    else:
                        responder.complete(status, [], b"")
            finally:
                responder.release_app()
        return guarded


def validate_proxy_policy(policy):
    if policy is not None and type(policy) is not ProxyPolicy:
        raise ValueError("proxy_policy must be a ProxyPolicy or None")
    return policy


def proxy_dispatch(policy, dispatch):
    if policy is not None:
        return policy._wrap(dispatch)

    def direct(raw, responder):
        headers = raw["headers"]
        if any(name.replace(b"_", b"-") == _TOKEN for name, _ in headers):
            raw = dict(raw, headers=[(name, value) for name, value in headers
                                    if name.replace(b"_", b"-") != _TOKEN])
        return dispatch(raw, responder)
    return direct
