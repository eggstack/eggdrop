# Configurable WebSocket write deadline fixture portability

The inherited RSGI WebSocket backpressure fixture on PR #7 was corrected
after an actual macOS timeout waiting for the first whole message to
complete. The limits candidate used a similar positive-completion
assumption for its 512 KiB write-deadline fixture. The same observed
pending-attempt witness now applies there to both ASGI and RSGI, ensuring
a small preconnect receive window can block the very first message
without falsely failing the readiness/plateau assertion. The configured
two-second deadline, 750 ms plateau, still-open peer, incomplete
producer work and actual exit from the pending write remain asserted.
No native deadline or production implementation changes.

The earlier 143/143 installed ordinary/free-threaded local results
and native Linux/Windows results apply to the predecessor. The new
exact-head matrix is required; no local post-reset execution is claimed.
