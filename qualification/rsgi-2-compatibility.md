# RSGI 2.0 compatibility qualification

Reference: [Granian v3.0.0](https://github.com/emmett-framework/granian/releases/tag/v3.0.0), released 2026-12-29, immutable commit `d302e8a135171a688036aebc3feb1ca288e2d5f7`. The same commit contains the 2.0 specification and asyncio implementation. Granian 2.8.10 remains the independent 1.6 reference in the main test environment. The 3.0.0 WebSocket differential uses a separate environment on the existing Linux ordinary/free-threaded CI jobs.

The HTTP preview and native writer abort gates merged in #30 and #31. The WebSocket preview uses the same bounded native transport and explicit version selection. It adds split reader/writer ownership, single acceptance, validated synchronous writer close, pre-accept denial, fragmented messages, independent read progress during stalled writes, and shutdown/cleanup. Equivalent admission, pending-read shutdown, backpressure and two-worker CPU cases run for both versions through the existing test helpers. The 1.6 reference and default remain unchanged. The scope version 2.0 identifies the selected preview API, not a full conformance claim.

The WebSocket candidate retains the first valid writer close code, seals writes but allows reader progress, emits the chosen close frame on application completion or explicit protocol close, and uses 1011 on application failure. No custom close reason, subprotocol selection or denial body is advertised. The separate released-reference differential checks the actual refusal, fragmented text/binary echo and close wire sequence; wider HTTP terminal behavior is still a separate gate.

Remaining independent gates:
1. Finish installed-wheel native ordinary/free-threaded qualification for the WebSocket change.
2. Extend isolated Granian 3.0.0 HTTP differential where needed, including terminal reader errors and watcher cancellation; do not infer full conformance from the WebSocket case.
3. Qualify authority and header preservation over actual enabled native HTTP/2 and HTTP/3 transport separately. Do not advertise those transports on the existing H1 runtime; native TLS and trusted proxy metadata remain separate.
4. Evaluate callback bindings and alternative Python runtimes only if requested; the current asyncio implementation is not a callback-host implementation.
5. Once the versioned RSGI gates pass, consider ASGI extensions separately with application-facing feature negotiation.

No change to listener trust, file selection, resource caps, worker topology or production dependencies in this tranche.
