# EggDrop development roadmap

This is an internal implementation plan, not a feature or release declaration.
The existing M0–M4 milestones describe the original delivery sequence; the
ordered production gates below refine the outstanding work. Each gate needs
its own narrowly scoped implementation, reviewed changes and reproducible
qualification. Passing one gate does not imply the next has passed.

## Foundation (M0–M4)

1. **M0:** Installable local bounded HTTP/1 ASGI subset against registry crates.
2. **M1:** Bounded native event bridge, streaming request/response bodies,
   disconnect wakeups, independent response completion and one-shot cleanup.
   Deferred trailers remain outstanding.
3. **M2:** Serving-loop lifespan/state, opt-in multiple Python loop threads,
   free-threaded overlap, bounded WSGI blocking workers and RSGI 1.6 HTTP.
   ASGI supports demand-driven upload reads after response commitment;
   WSGI/RSGI retain their respective upload semantics.
4. **M3:** Bounded ASGI/RSGI 1.6 WebSocket adapter, one-listener foreground
   CLI, prebound listener ownership, validated configuration, readiness,
   overload/recovery, graceful application drain and opt-in authenticated
   loopback proxy metadata. Process supervision, Unix sockets and long
   operational qualification remain outstanding.
5. **M4:** Native installed-wheel qualification, release packaging and upstream
   transport integration. Platform support and public exposure remain gated.

Baseline: [main after #27](https://github.com/eggstack/eggdrop/commit/f42e05be713319de726587decea3e5c460acbc43)
and [native qualification](https://github.com/eggstack/eggdrop/actions/runs/53109119228).
All six jobs passed 187 installed-wheel tests each on Linux x86-64, macOS ARM64 and
Windows x86-64 with ordinary CPython 3.12 and free-threaded 3.14t, including
GIL-off checks after framework imports. The short sustained-load fixture
proved bounded admission, overload, recovery and drain for four adapter
paths. It was not a release throughput, long soak, production leakage or
public network test. See [configuration](../docs/reference/configuration.md)
and [limits](../docs/reference/limits.md) for the actual supported surface.

## Ordered production gates

The targets below are proposed acceptance criteria, not measured results.
Record exact product and upstream commits, installed artifact hashes,
interpreter/GIL state, platform, fixture configuration, outcomes and skips
for every gate. Fail closed on a missing prerequisite or unsupported feature.
Do not weaken existing resource, trust, cleanup or platform tests to pass
a new capability.

### P1. Complete explicit RSGI 2.0 compatibility

**Status:** 1.6 baseline qualified; [#30](https://github.com/eggstack/eggdrop/pull/30)
merged the opt-in HTTP preview and [#31](https://github.com/eggstack/eggdrop/pull/31)
merged native writer abort. The split WebSocket preview is the next candidate,
with the existing native matrix and separate Granian 3.0.0 reference gate. Keep explicit version selection and the existing
1.6 API/default unchanged; do not infer a version from app behavior.

- Gate P1a: finish preview HTTP/lifecycle qualification against the immutable
  [Granian 3.0.0 specification](https://github.com/emmett-framework/granian/blob/d302e8a135171a688036aebc3feb1ca288e2d5f7/docs/spec/RSGI.md)
  and installed reference runtime in an isolated environment separate from
  the 1.6 reference. Check actual scopes, headers, bounded reads, direct/file
  and streaming responses, callback ownership and terminal reader errors.
- Gate P1b: split writer abort and response completion. Test partial stream
  abort, pending concurrent operations, exact declared-length exhaustion,
  no-body and suppressed responses, cancellation and owner disappearance.
  Never report abort after completion or falsely acknowledge undelivered
  bytes; recover admission exactly once.
- Gate P1c: split WebSocket reader/writer lifecycle, single accept, supported
  close-code validation, backpressure, simultaneous disconnect and pending
  operations. Do not advertise custom close reasons or unsupported variants. Distinguish pre-accept HTTP refusal from post-accept close
  frames; require actual wire evidence, not only mocks.
- Gate P1d: differential asyncio reference tests and all unchanged 1.6 tests,
  real wire positive/negative cases and framework examples across the
  ordinary/free-threaded native matrix. Every advertised operation must
  have an acceptance/refusal/cleanup test; zero newly ignored required
  cases. Callback-host variants and alternative event runtimes are separate
  work. Modern transport-specific scopes remain P6 gates.

Exit: an explicit, documented RSGI 2.0 asyncio surface matching the qualified
reference behavior. Until then label it a preview and list omissions.

### P2. Complete useful ASGI and WSGI extension contracts

**Status:** ASGI HTTP advertises 2.3, WebSocket 2.5, and HTTP path-send
over the existing native descriptor-backed file response. Local ordinary
and free-threaded application/framework tests exercise path-send, HEAD,
bounds, cancellation and recovery. Fresh installed-wheel cross-platform
qualification and file mutation/short-read witnesses remain separate gates.
Denial-response, trailers and zero-copy send are unadvertised. WSGI supports
the current bounded blocking subset.

- Check ASGI specification/version semantics against real wire and framework
  tests. Advertise extensions only when the active transport implements them.
- WebSocket HTTP denial-response requires the upstream close-after-response
  contract. Qualify refusal head and streaming body, disconnect mid-denial,
  physical connection close and no subsequent H1 reuse. Ordinary tunnel
  denial does not prove this behavior.
- Qualify descriptor-backed path-send file mutation, short reads and
  platform/transport fallbacks. Evaluate zero-copy separately via a real
  OS send path; do not equate a descriptor-backed response with zero-copy.
- Implement trailers only with an actual upstream response-trailer path:
  verify final body/trailer ordering, invalid fields, no-body responses,
  incomplete streams, and per-protocol advertisement.
- Evaluate WSGI `wsgi.file_wrapper` against PEP 3333 and real file I/O, with
  iterator close exactly once on normal completion, disconnect and failure;
  document thread safety and the actual optimization. Do not relax existing
  file-access policies or claim unsupported full duplex.

Exit: each extension independently negotiates and has real native wire
tests, inverse cases and ordinary/free-threaded framework regression tests.
Unsupported upstream functionality remains unadvertised; do not wait on
unrelated extensions to begin process-supervisor design.

### P3. Process ownership and bounded recovery

**Status:** Single foreground process can serve with multiple loop threads;
application drain is cooperative. A blocked Python handler or blocking
executor cannot be safely killed as a thread. The current listener does not
provide worker restart or an outer hard process termination bound.

- Start with an opt-in supervisor owning one loopback child. Define a
  versioned readiness receipt after actual bind/startup, child identity,
  startup timeout, liveness vs readiness, and an explicit shutdown state
  machine. Never report ready after failed startup or stale child receipt.
- Implement finite process-level grace, termination escalation, kill and
  reap, bounded restart policy/backoff and attempt budget, and terminal
  failure after exhaustion. Preserve default foreground CLI behavior.
- Qualify cooperative and noncooperative ASGI/RSGI/WSGI apps, blocked
  shutdown callbacks, child crash, startup failure, repeated restart,
  parent termination and duplicate shutdown. Proposed initial fixture:
  10-second startup budget, configured 3-second worker grace followed
  by up to 2 seconds for forced stop/reap, five repeated cycles; measure
  actual timing with separate documented platform tolerance, and require
  no orphan child, listener or unowned process. No thread-kill claim.
- Add multi-process workers and safe listener handoff separately: explicit
  platform-owned handles, exactly one transfer, known recipient, close on
  failure, no arbitrary descriptor adoption or double close. Existing
  prebound listener ownership is a same-process feature, not proof of
  cross-process activation. Test Linux/macOS/Windows behavior separately.

Exit: owned child recovery and process failure containment demonstrated
through real subprocesses and normal CLI, including both Python builds.
A noncooperative application cannot hold the owning supervisor indefinitely.
Unix sockets/service-manager integration are subsequent distinct gates.

### P4. Operational metrics, bounded resources and release-mode soak

**Status:** Short overload/recovery fixtures and local admission counters
exist. They do not establish sustained resource behavior or production
observability.

- Add truthful bounded counters/gauges for connections, admissions,
  rejections, active requests/streams, worker readiness/restarts, deadlines,
  queue depth/age, response latency and cleanup. Never put arbitrary paths,
  headers, secret values, exception bodies or user IDs into metric labels.
  Keep metrics local/explicitly authorized and avoid per-request allocation
  or unbounded label cardinality.
- Audit Python callback delivery and blocking-executor capacity; test stalled
  callbacks, slow upload/download, canceled pending I/O, simultaneous WS
  and HTTP, oversized and malformed inputs and abrupt peer loss. Measure
  actual release-mode queue maxima and refusal behavior, not only throughput.
- Proposed initial soak: 30-minute warm-up, 2-hour mixed steady load and
  separate 24-hour endurance run; 10 overload/recovery bursts per interface,
  with ASGI HTTP/WS, threaded ASGI, RSGI HTTP/WS and WSGI represented. Include
  a blocked WSGI iterator, long-lived WS, slow peers and forced child restart.
- Require no silent request loss, unexpected crashes, duplicate completion,
  admission overrun or persistent live ownership after drain. Compare
  warmed baseline RSS, threads and descriptors against repeated equal-load
  intervals and after final drain; require no monotonic unbounded growth
  and publish raw trends plus explicit per-platform tolerance. Queue limits
  must never exceed configured caps. Report throughput and latency
  percentiles at fixed resource settings, hardware and interpreter; do not
  prescribe a performance claim before measurement.

Exit: reproducible release-mode evidence, bounded resource behavior, a
diagnostic guide and restart/overload operational procedures. Debug wheels
and short fixtures do not count toward endurance qualification.

### P5. Production backend behind a trusted reverse proxy

**Status:** Current H1 runtime binds numeric loopback addresses. Authenticated
private forwarding metadata has synthetic local TCP proof. Real production
proxy and TLS termination qualification remain outstanding.

- Qualify an exact supported proxy version/configuration over controlled
  local fixture traffic: TLS at proxy, private origin access, metadata
  overwrite/authentication, header stripping, duplicate/malformed/spoofed
  input refusal, HTTP and WS schemes/authority, upload streaming, overload,
  timeout and disconnect propagation.
- Test teardown during half-open sockets, slow clients, proxy restart and
  upstream failure; verify the origin never accepts untrusted forwarded
  metadata or leaks trust credentials. Document an operator runbook and
  supported trust/topology limits. Do not broaden default listener binding.
- Review both network and application admission limits and security/privacy
  boundaries with the exact release candidate and dependency audit.

Exit: applicable P1–P4 gates for the advertised surface plus real proxy fixture
and deployment/security review. A production-ready private H1 backend
behind that proxy is a distinct claim from a public Internet-facing server;
unsupported optional extensions must be explicit.

### P6. Direct native TLS/H1, H2 and H3

**Status:** Direct EggServe server 0.5.4 H1 is the shipped transport.
EggServe Core passive completion is a separate upstream prerequisite;
unreleased APIs must not become shipping Git pins. The previous isolated
TLS/PQC transport experiment was not integrated. Native authority mapping
already exists for future transport request projection; RSGI 1.6 separate
authority exposure and actual H2/H3 behavior still need proof.

- Gate P6a: released registry upstream owning passive completion, with
  exact lock and tested shutdown/cancellation. Qualify direct local TLS/H1,
  ordinary and strict algorithm policy, trusted and rejected certs, ALPN and
  WSS; reject insecure fallback. State negotiated algorithms separately from
  PKIX or regulatory compliance. No public binding default change.
- Gate P6b: H2 actual transport, authority/header preservation, streaming,
  trailers only when supported, multiplexing, per-connection/stream bounds,
  slow peers, resets, GOAWAY and cleanup; H2 extended CONNECT/WebSockets
  independently qualified rather than inferred from HTTP.
- Gate P6c: H3 actual QUIC transport: separate connection/stream caps,
  ALPN, trust-policy checks, loss/reordering, deadline and ownership
  behavior, clean fallback only where safe and authorized. No replay of
  non-replayable bodies and no silent policy downgrade. H3 WebSocket or
  extended CONNECT and any 0-RTT behavior need independent explicit gates.
- Require native ordinary/free-threaded installed-wheel evidence where
  supported and a separate standalone public exposure threat review,
  admission/handshake budgets and release qualification. Do not equate
  hybrid key agreement with complete CNSA or regulatory compliance.

Exit: protocol-specific supported surface documented and verified, with
actual demand-driven transports and resource/lifecycle behavior. Passing
P5 does not imply P6, and P6 is not required for a narrowly qualified
private H1 backend.

### P7. Artifact, release and support matrix

**Status:** CI builds and installs debug wheels across three OS families;
no release provenance or broader platform qualification is established.

- Establish explicit supported Python and platform matrix. Start with
  currently tested CPython 3.12/3.14t and evaluate 3.11, 3.13, 3.15t when
  stable/eligible, Linux ARM64, musl and Intel macOS. List missing lanes
  honestly; no platform is supported merely because cross-compilation works.
- Produce locked release wheels and source distribution with exact
  dependencies, license/dependency/security audit, provenance and hashes;
  install the actual artifacts in clean native environments. Check examples,
  CLI/config, malformed input and framework matrix, and verify GIL still
  disabled after required imports on every supported free-threaded lane.
- Exercise upgrade/rollback of supported artifacts/config, verify package
  metadata and documentation, and record the exact qualified tree. Prepare
  release candidate for maintainer review. Actual tagging, registry
  publication and deployment are separate maintainer actions.

Exit: reproducible attributable artifacts, security review, qualification
report and user-facing support/limits. Public standalone release also
requires P6; a narrowly scoped proxy-backend release requires P5. No
publication or compliance claim follows automatically.

## Later feasibility

After the core server gates, evaluate gRPC (native H2, trailers and streaming
first), WebTransport (native H3 and ownership/resource security first) and
other optional protocol surfaces against concrete use cases. FastCGI is
lower priority: only investigate if an actual deployment need outweighs
adapter maintenance. None is a current implementation commitment.

Architecture references: [EggServe downstream service contract](https://github.com/eggstack/eggserve/blob/700565fe4d44ec24abbac2189c22bee6a676982f/docs/downstream-app-server.md),
[ASGI](https://asgi.readthedocs.io/en/latest/specs/www.html),
[WSGI](https://peps.python.org/pep-3333/),
[RSGI 1.6](https://github.com/emmett-framework/granian/blob/1dea08ec6331c17fbbc6ef6c4a4b92847878fc98/docs/spec/RSGI.md),
[RSGI 2.0](https://github.com/emmett-framework/granian/blob/d302e8a135171a688036aebc3feb1ca288e2d5f7/docs/spec/RSGI.md),
[PyO3 free threading](https://pyo3.rs/v0.30.1/free-threading.html).
