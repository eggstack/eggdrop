# Published transport qualification

This isolated native contract is not an EggDrop support test. It does not change
EggDrop's Cargo dependency graph, Python wheel, listener or supported protocols.
EggDrop still exposes HTTP/1.1 on numeric loopback addresses only.

Run `python qualification/transport/check.py` with Python 3.12 and Rust 1.89.
The runner downloads two public registry archives, checks their SHA-256, embedded
VCS provenance, and exact locked EggServe/EggNet TLS dependencies. It builds only
the extracted release packages, using their unchanged Cargo locks. The Core
archive receives a disposable separate test target; no production code in either
archive changes. All test servers and clients use ephemeral loopback ports and
fresh local test certificates. There are no persistent trust changes.

The new contract tests exercise:

- the compatibility Core listener's strict hybrid TLS 1.3 TCP configuration,
  certificate trust and hostname rejection, refusal of classical-only peers,
  negotiated X25519MLKEM768, and explicit HTTP/1.1 or HTTP/2 ALPN;
- canonical version, HTTPS scheme, raw target/query, authority, duplicate header
  values, socket endpoints and available TLS metadata on actual HTTP/1.1,
  HTTP/2 and HTTP/3 connections;
- the Core's ordinary H3 identity path (not a strict hybrid configuration).

The separate archived tests exercise TLS bridge duplex behavior, H2
multiplexing, H3 request lifecycle on peer close, and the direct H3 adapter's
explicit required-hybrid handshake and negative trust/classical cases. The
test runner requires the expected number of actual passing, non-ignored tests.

## Product transport integration boundaries

| Surface | Released upstream | EggDrop integration needed |
|---|---|---|
| TLS over H1 | eggserve-server 0.5.4 caller-owned H1 driver accepts decrypted IO; its own listener remains TCP-only. Its compatibility `tls` and `http2` features are inert. | Use a narrow TLS-owning transport facade or migrate to the published compatibility Core for native secure listener ownership. Do not build an independent HTTP or TLS parser. Preserve typed startup/completion and shared limits, admission and shutdown. |
| TLS identity/PQC | eggnet-tls 0.2.7 validates identity, ALPN, explicit provider and optional client authentication. Core exposes `require_hybrid_tcp_config` for its TCP listener. | Add explicit PEM identity configuration, bounds and fail-closed validation before startup; qualify private CA/hostname failure and strict hybrid vs compatibility policy across actual installed wheels. Server identity certificate policy is separate. |
| HTTP/2 | Core 0.5.4 owns H2 multiplexing and ALPN routing. | Add explicit transport/config choice and preserve shared application semaphore across streams; real per-stream lifecycle, backpressure, HTTP response semantics and recovery tests. |
| HTTP/3 | Core and eggserve-h3 0.5.4 own QUIC/H3. Core's standard identity path and H3's separate strict PQC assembler are different surfaces; Core's `http3_identity` is not evidence of strict hybrid selection. H3 remains experimental. | Separate UDP endpoint ownership, readiness and shutdown; explicit hybrid wiring needs proof. Qualify stream cancellation, pressure and budgets, UDP/TCP resource caps and actual version/session metadata through each adapter. |
| WebSocket | H2/H3 generic extended CONNECT capability is not the H1 upgrade. | EggDrop currently accepts only HTTP/1.1 GET/Upgrade, emits an HTTP/1.1 handshake and writes `ws` + `1.1` in scopes. Qualify H1 WSS separately and derive its scheme from authenticated transport; never advertise H2/H3 WebSockets until a protocol-specific handshake and stream lifecycle are qualified. Reject unsupported CONNECT rather than dispatch it to an unrelated HTTP application. |

The native HTTP bridge currently projects the canonical request version,
connection scheme and observed socket addresses but copies ordinary headers
only. HTTP/2 and H3 carry authority separately. For ASGI,
[the HTTP/WebSocket contract](https://asgi.readthedocs.io/en/stable/specs/www.html)
requires authority to become a single effective Host header, with pseudo-fields
excluded. RSGI and WSGI adapters need their own version, scheme and authority
contract checks, including WSGI's `HTTP_HOST` and `SERVER_PROTOCOL` under
[PEP 3333](https://peps.python.org/pep-3333/). Do not infer Host from a TLS SNI
name or an untrusted forwarding header. Maintain header limits and duplicate
Cookie behavior; do not merge Set-Cookie values. H3 canonical TLS metadata
does not report SNI, so do not fabricate it.

The first product milestone should be a loopback-only opt-in TLS/H1 listener
with actual certificate verification, strict hybrid mode, four adapter HTTP
scopes, ASGI/RSGI WSS and existing free-threaded, cancellation and limits
tests. Then qualify H2 HTTP without H2 WebSockets; only after that add H3 HTTP
and separate protocol-specific extended CONNECT. Keep the default and
dependency-minimal H1 path, and ensure both backends have equivalent owner
completion and failure semantics. Test staged product changes on ordinary
and free-threaded installed wheels before changing the supported-behavior docs.

X25519MLKEM768 key exchange is a hybrid transport property, not proof of full
CNSA 2.0 algorithm/PKIX compliance. The fixture uses local conventional
certificate identities, does not prove ML-DSA authentication, validated
modules or a full compliance profile, and does not prove public deployment
security.

## Narrow H1 owner lifecycle contract

The isolated `tls-pqc`-only build exercises the exact published Core with a caller-owned numeric loopback TCP listener, an ephemeral trusted strict-hybrid H1 identity and no H2/H3 activation. One fixture calls Core `ServerHandle::wait()` after a completed request, without a shutdown call, to observe that it initiates shutdown rather than acting as passive completion. A second keeps the handle in one owner task, publishes readiness, lets an idle request complete, then holds an active authenticated request until an explicit shutdown signal transitions the runtime to draining. It releases that request and requires the actual response bytes, clean completion and closure of the listener. Both fixtures have bounded deadlines.

This is a disposable Rust contract, not an EggDrop server or Python API. An upstream passive completion API would simplify future ownership and unexpected terminal observation, but if the owner task can preserve actual readiness/drain/response/clean completion with existing published APIs, it is not a prerequisite for an isolated H1 secure listener. Qualification is pending; forced shutdown, error propagation and Python free-threaded lifecycles still need installed-wheel proof before product integration.
