# Installed-wheel sustained load

Run the fixture after building and installing the locked wheel in a clean
environment. The routine installed-wheel test runs twenty bursts per adapter
on the existing native matrix (ordinary CPython 3.12 and free-threaded 3.14t).
For longer individual runs:

```sh
python -I qualification/soak.py --adapter asgi --bursts 300 --hold 0.15
python -I qualification/soak.py --adapter threaded-asgi --bursts 300 --hold 0.15
python -I qualification/soak.py --adapter wsgi --bursts 300 --hold 0.15
python -I qualification/soak.py --adapter rsgi --bursts 300 --hold 0.15
```

Use a fresh interpreter for each run. The CLI caps bursts at 600, slow holds
at 0.5 seconds, request response size at 64 KiB, and has finite deadlines.
All sockets bind numeric loopback and every client connection is closed.
There is no network service or benchmark against other projects.

Each adapter has global application capacity four. Eight warmup requests are
separate from each repeated burst: two fast and two slow requests are admitted
and held, a fifth receives an exact 503, then fast requests finish while the
slow pair remains held, all four permits recover, and a new request succeeds.
The final active request drains after admission seals; the new request is
refused and the listener and named Python workers terminate. Because each holder is precommit, EggServe's service cap refuses the burst's
fifth request before native application admission, so the native rejection
counter remains zero; wire 503s are counted separately. The sealed request
also stays outside application-rejection accounting. Native admission deltas, typed completion, application counts, payloads and GIL-off
assertions are correctness gates. Timeouts fail rather than report partial
success; an unsuccessful child produces its actual stderr/stdout in CI.

Each fresh process emits JSON with actual Python/platform, concurrency,
burst count, wall duration, expected-status latency p50/p95/max, and
phase snapshots at baseline, warmup idle, first/middle/final held and idle,
recovery and shutdown. Counters are process-wide, including the in-process
local client and instrumentation; client-loop tasks do **not** count worker
loop tasks. App active/peak/started/completed are implementation-independent,
and the native owner's admission snapshot counts all workers. Linux provides
current/peak RSS, OS threads and a /proc descriptor count (including the
descriptor used to list it). macOS measures current RSS using ps and
peak RSS using getrusage; POSIX native FD counts are not treated as equivalent.
Windows measures process working-set and peak working-set plus handle count
using documented OS interfaces; handle count is not an FD count. Unsupported
metrics are null; Python thread and client-loop task counts are portable.

Use repeated idle RSS samples as a trend for follow-up, not an absolute CI
threshold: allocator retention, interpreter startup, platform and debug wheel
builds influence observations. These short runs exercise real concurrency
and repeated recovery, not hours/days of production traffic, sustained
throughput comparison, memory-leak proof, or public-deployment qualification.
