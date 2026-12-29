# RSGI WebSocket backpressure fixture portability

Native macOS ordinary CPython run [52634605063](https://github.com/eggstack/eggdrop/actions/runs/52634605063),
job [162881146534](https://github.com/eggstack/eggdrop/actions/runs/52634605063/job/162881146534),
failed the original test at its initial three-second readiness wait.
The test only signaled readiness after a *completed* 1 MiB send.
The deliberately small preconnect receive window and paused reads can
block the first message, so zero completions are a valid stalled state.

The fixture now drives each send task to its first suspension before
latching the exact pending attempt. With no competing send or lock holder,
that suspension is the actual write/completion wait. An observed 750 ms
unchanged pair of completed count and pending attempt establishes the
plateau, including zero completions only when attempt one is actually
pending. The peer's paused-reading transport sends a real inbound
message, received by the same application while the pending pair is
unchanged. Connection abort, application cleanup, shared admission 503
during the stall and subsequent actual HTTP 200 are asserted. No
production transport or timeout changes are included.

This is a fixture portability correction, not proof that the failed
macOS job passed. The original Linux installed-wheel evidence applies to
the predecessor. The corrected exact-head matrix must run again.
The cloud workspace was reset; local execution of this correction is
not claimed until observed.
