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
   M2c adds a qualified bounded WSGI blocking worker lane. Next: RSGI native typed interface,
   independent tests, and more extensive cross-loop resource qualification.
4. **M3:** WebSocket codec on EggServe's tunnel capability; supervisor, worker
   restart, prebound listeners, Unix sockets, user-facing CLI/config, metrics,
   meaningful load/soak/chaos tests. Never claim thread-kill isolation.
5. **M4:** platform artifact matrix, verified ordinary and free-threaded
   wheels including 3.14t, look at 3.15t and aarch64. H2/H3/PQC through
   separately qualified upstream runtime/transport gates. No public exposure
   before explicit security review and release qualification.

Architecture references: [EggServe downstream service contract](https://github.com/eggstack/eggserve/blob/700565fe4d44ec24abbac2189c22bee6a676982f/docs/downstream-app-server.md),
[ASGI](https://asgi.readthedocs.io/en/latest/specs/www.html),
[WSGI](https://peps.python.org/pep-3333/),
[RSGI](https://github.com/emmett-framework/granian/blob/master/docs/spec/RSGI.md),
[PyO3 free threading](https://pyo3.rs/v0.30.1/free-threading.html).
