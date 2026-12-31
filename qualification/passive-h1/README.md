# Passive H1 integration rehearsal

This is a disposable qualification wheel, not an available EggDrop deployment
configuration. It is built from the frozen EggDrop main at
`ac8fba5415776c54a0eb9ae509844fc1f5543e9b` and the merged EggServe source
at `a514d797a4b5b3ca45fb5c45c97914e35f5a7f15`. No product manifest,
lockfile, Python API, public service or registry publication is changed.

The runner copies the existing bridge, changes only the temporary native
owner to Core H1 with strict hybrid TLS, and derives a temporary Cargo
lock using local source patches. It verifies the relevant packages resolve
once from that source and no HTTP/2 or HTTP/3 runtime is active. The identity
is generated locally, with bounded DER inputs checked before consuming a
listener. The client verifies trust, localhost name, ALPN and negotiated
X25519MLKEM768, never suppressing validation. This is a hybrid key-exchange
proof with a conventional ephemeral certificate, not a whole-CNSA claim.
The original direct runtime and installed-wheel matrix remain unchanged.

The installed free-threaded fixture checks HTTPS scheme and HTTP Host for
ASGI (both scheduling models), RSGI and WSGI; wrong name, unknown root and
classical-only negotiation must fail. WSS must actually negotiate H1 upgrade
and return the adapter's scheme before being considered supported by the
fixture. The passive owner reports actual readiness, handles repeated
requests without triggering shutdown, then observes explicit stop and
completion while a held application response drains. Exact upstream native
handle unit tests separately cover terminal error, owner cancellation,
graceful and force paths. Linux and Windows free-threaded runs come first;
macOS rehearsal and any production integration remain unqualified.

## HTTP/2 and HTTP/3 follow-up

The current application Bridge merely iterates ordinary header entries,
while upstream canonical RequestHead exposes `authority()` separately
and the prior published transport fixture verifies authority even when
ordinary Host is absent. A separate normalization stage should project
canonical authority to exactly one Host for HTTP/2/3, reject conflicting
or ambiguous Host, keep remaining duplicate headers and opaque bytes,
and preserve HTTP/1 behavior and request/header bounds. RSGI Scope currently
sets authority to None; a verified canonical value should be projected
there rather than fabricated from a socket address or proxy header.
Test default ports, IPv6 authority, absent and conflicting Hosts,
separate trusted-proxy precedence, and both protocol-specific fixtures
before enabling either transport. HTTP/2/3 extended CONNECT is not H1
WebSocket upgrade and is outside this lane.
