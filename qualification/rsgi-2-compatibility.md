# RSGI 2.0 compatibility qualification

Reference: [Granian v3.0.0](https://github.com/emmett-framework/granian/releases/tag/v3.0.0), released 2026-12-29, immutable commit `d302e8a135171a688036aebc3feb1ca288e2d5f7`. The same commit contains the 2.0 specification and asyncio implementation. Granian 2.8.10 remains the independent 1.6 reference in existing tests; the 3.0.0 runtime is not installed by this change.

Initial gate: explicit version selection; H1 scope, no-argument lifecycle, bounded HTTP reads and streaming writes, direct/file response validation, disconnect, owner cleanup, CLI/TOML, absence of WebSocket upgrade, and all unchanged 1.6 reference tests. Run the installed-wheel native matrix with ordinary and free-threaded interpreters. Scope version 2.0 identifies the selected preview API, not a full conformance claim.

Remaining independent gates:
1. The candidate writer abort gate uses the opt-in native terminal arbitration and installed-wire tests. Exact final handoff is the conservative cutoff, not proof of physical delivery. HEAD/no-body abort is a no-op returning false; the application keeps its permit through owner cleanup. Confirm actual native CI before claiming interruption compatibility.
2. Split WebSocket read/write ownership and close-code validation, preserve single acceptance and bounded send/backpressure, distinguish pre-accept HTTP refusal from post-accept close frames.
3. Run an isolated released Granian 3.0.0 differential fixture (separate environment from the 1.6 reference), including terminal reader errors and watcher cancellation. Check actual runtime-specific binding behavior, not only prose.
4. Qualify authority and header preservation over actual enabled native HTTP/2 and HTTP/3 transport separately. Do not advertise those transports on the existing H1 runtime; native TLS and trusted proxy metadata remain separate.
5. Evaluate callback bindings and alternative Python runtimes only if requested; the current asyncio implementation is not a callback-host implementation.
6. Once the versioned RSGI gates pass, consider ASGI extensions separately with application-facing feature negotiation.

No change to listener trust, file selection, resource caps, worker topology or dependencies in this tranche.
