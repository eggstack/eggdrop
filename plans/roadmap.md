# EggDrop development roadmap

1. **M0:** installable, tested local bounded H1 ASGI proof against registry
   crates. Exact lock and CI. State this as an experimental subset.
2. **M1:** Native event bridge with bounded byte and message budgets, separate
   response-head and streaming body commitment, terminal error/disconnect
   wakeups, one-shot cancellation, deferred trailers and task lifetime.
   No blocking thread waits for chunk I/O. ASGI 2.5 HTTP wire suite and framework tests.
   M1a native disconnect wakeups and M1b bounded response streaming are
   implemented, including response completion independent of app cleanup.
   M1c adds bounded demand-driven request streaming.
3. **M2:** N Python loop threads, bounded dispatch and per-loop lifespan/state;
   startup readiness, shutdown drain, and cooperative cancellation. M2a
   implements the single serving-loop lifespan/state contract; M2b adds
   opt-in multiple serving loops and local free-threaded CPU-overlap evidence.
   M2c adds a qualified bounded WSGI blocking worker lane. M2d targets the
   published RSGI 1.6 HTTP interface with direct native file/stream response
   and pinned reference wire tests. ASGI HTTP supports demand-driven upload reads after response
   commitment. Remaining HTTP gaps include expanded disconnect/lifecycle and
   cross-platform qualification; WSGI/RSGI retain their existing upload semantics. RSGI 2.0 is a
   separate interface decision after an actual stable reference release.
   WSGI qualification includes Flask, Django and stdlib reference wire tests.
   Continue ASGI completeness and adapter-specific compatibility.
4. **M3:** ASGI WebSocket codec on EggServe's tunnel capability with bounded
   native I/O; RSGI 1.6 WebSocket adapter over the same bounded native transport.
   Shared listener limits expose validated finite resource/deadline settings.
   ASGI HTTP denial-response extension requires an upstream service-level
   close-after-response contract; ordinary tunnel denial leaves H1 reuse possible.
   Foreground CLI over one listener, followed by process supervision, worker
   restart, prebound listeners, Unix sockets, configuration files, metrics,
   meaningful load/soak/chaos tests. Never claim thread-kill isolation.
5. **M4:** platform artifact matrix, verified ordinary and free-threaded
   wheels including 3.14t, look at 3.15t and aarch64. H2/H3/PQC through
   separately qualified upstream runtime/transport gates. No public exposure
   before explicit security review and release qualification.

Architecture references: [EggServe downstream service contract](https://github.com/eggstack/eggserve/blob/700565fe4d44ec24abbac2189c22bee6a676982f/docs/downstream-app-server.md),
[ASGI](https://asgi.readthedocs.io/en/latest/specs/www.html),
[WSGI](https://peps.python.org/pep-3333/),
[RSGI 1.6](https://github.com/emmett-framework/granian/blob/1dea08ec6331c17fbbc6ef6c4a4b92847878fc98/docs/spec/RSGI.md),
[RSGI 2.0 development specification](https://github.com/emmett-framework/granian/blob/09ca3c3e8b96dd1bf63b8b6919e34eb45ed23801/docs/spec/RSGI.md),
[PyO3 free threading](https://pyo3.rs/v0.30.1/free-threading.html).
