# Historical qualification: EggApp → EggDrop

The following pre-rename results refer to the exact former EggApp source and artifact names, not the renamed distribution. EggDrop is now the official name. Fresh qualification follows the historical records.

# M0 qualification — 2026-12-27

Local Linux x86-64 installed artifact proof; Rust 1.89.0 (official channel
manifest SHA-256 checked), maturin 1.14.1, registry-only EggServe direct
server 0.5.3 and primitives 0.2.5, locked cargo graph.

- CPython 3.12.16: built and installed cp311-abi3 debug wheel. 8/8 real
  loopback tests passed, including FastAPI 0.141.1 + Starlette 1.6.0 JSON
  route (200) and invalid parameter (422).
- CPython 3.14.11t: built and installed cp314-cp314t debug wheel from the
  same Rust/Python source and lock. Verified Py_GIL_DISABLED and GIL
  disabled before and after importing eggapp, and after actual FastAPI /
  Pydantic imports and requests. 8/8 real loopback tests passed.
- Both suites exercised byte metadata/duplicate response cookies,
  percent-decoded path, raw query, terminal empty-body event, invalid event
  order, sanitized error, request body ceiling, application saturation
  and recovery, actual peer disconnect followed by recovery.
- Rust fmt and check passed. No publish/tag; wheel type local
  manylinux_2_34_x86_64 (not the planned cross-platform release matrix).
  CI workflow not run remotely; macOS and Windows not yet qualified.
- Not a full ASGI specification implementation; buffered H1 requests and
  responses only, no lifespan, streaming, WebSockets or multi-loop proof.
  Those are next milestones.

Local wheel SHA-256s (recorded from built files, not published):
a25d9b617aa281645c944bfac9b1125a89e8bb3a0528afb50bcba749e9f5f3df  dist/eggapp-0.1.0-cp311-abi3-manylinux_2_34_x86_64.whl
280a48220f43ade530c32db7863a5d5fb7f817deb8072c7f3510ae8f9f872d2c  dist-ft/eggapp-0.1.0-cp314-cp314t-manylinux_2_34_x86_64.whl
f23b48a105cf2863e43a12f50653f716b30157b8b69791aab5649f305b99ab74  Cargo.lock

# M1a qualification — 2026-12-27

Restored and verified the immutable M0 source archive
`32911434dcb70a7d0780d40233d0ad5d855e5c8da3d5f0cd42a51efe2b1788fc`.
Registry dependencies and Cargo.lock unchanged. Rust 1.89.0, maturin
1.14.1; fresh installed Linux x86-64 debug wheels, CPython 3.12.16 and
CPython 3.14.11t. Both suites passed **10/10** with actual sockets and
the same installed FastAPI/Pydantic framework versions as M0.
Rust formatting and locked check passed. Free-threaded interpreter
verified GIL disabled before and after extension import, and after
framework import and requests.

New wire witnesses:
- Peer disconnect wakes an ASGI receive with `http.disconnect` while
  `asyncio.sleep` is forbidden. Cancellation-resistant asynchronous
  cleanup retains the app permit: another request gets 503, and after
  cleanup and owner task completion another request gets 200.
- A real transport handler deadline expires before Python registers the
  disconnect callback. Registration afterwards returns false (already
  cancelled), and duplicate registration is rejected. No app ran.

One at-most-once native signal per cancelled request; no periodic
Python polling and no blocking worker waiting on a coroutine. Callback
scheduling and cooperative cancellation still depend on the interpreter
and application loop being alive and responsive. This remains a
buffered, single-loop H1 subset, not production qualification. macOS and
Windows CI remain unrun; streaming, lifespan and multi-loop remain open.

M1a local wheel and lock SHA-256s (not published):
4d856943218b00779e25d29ef4b74689ea6400b4790f668ca85d1e9d49a2f3f7  dist/eggapp-0.1.0-cp311-abi3-manylinux_2_34_x86_64.whl
5634b09791d74e9a1f136f41aed25e73bb8539cf6936e3ee84d4e9b0df449ed7  dist-ft/eggapp-0.1.0-cp314-cp314t-manylinux_2_34_x86_64.whl
f23b48a105cf2863e43a12f50653f716b30157b8b69791aab5649f305b99ab74  Cargo.lock

# M1b qualification — 2026-12-27

Restored immutable M1a source archive SHA-256
`d456e0d1d741a97d65777cdfd60a425a6c5616afc52e57ea4a511c370d3361ab`.
Same EggServe releases and Rust 1.89.0; bytes 1.12.2 and futures-core
0.3.34 are now direct dependencies at their existing locked versions (no
registry package/graph version changes). Rust fmt and locked check passed.
Built and installed fresh Linux x86-64 debug wheels with maturin 1.14.1,
CPython 3.12.16 and 3.14.11t; **17/17 tests passed in each interpreter**.
GIL disabled before and after extension import, and after actual framework
imports and requests in 3.14t.

New real-wire evidence:
- First chunk arrives before application completion; subsequent >2 MiB
  body received exactly in chunked framing; terminal chunk observed.
- Starlette StreamingResponse sends its first yield while generator waits,
  then second yield and normal terminal chunk.
- Known-length response preserves six declared bytes; premature producer
  EOF cannot fabricate full-length body or send a second response.
- Producer exception after first chunk closes connection without terminal
  chunk, second status or reflected exception; exception before first
  body event yields sanitized 500 instead.
- A paused real reader stalls the 32 MiB producer before full production,
  while the Python loop remains runnable. Aborting the socket triggers
  cleanup, another request is rejected with 503 until cancellation-resistant
  cleanup completes, then a new request receives 200.
- M1a 10-test suite still passes including admission, header bytes,
  framework JSON and validation, no polling, and late callback cancellation.

Bounded bridge: four 64 KiB channel slots, with a single writable callback
armed only when full. The transport may hold another frame and OS buffers;
this is not a whole-process memory cap. Streaming errors are terminal,
producer success is marked only on successful ASGI app completion. The
native disconnect guard moves into the streamed body; dropped streams
cancel the application rather than detaching it. Single-event replies and
request bodies remain buffered; no lifespan, background-task semantics,
trailers, WebSockets, multiple loops or native macOS/Windows proof yet.
A per-response 10s EggServe no-progress write timeout is configured; no
long-lived streaming idle/deadline qualification is claimed. No publishing.

M1b local wheel and lock SHA-256s (not published):
903459fb752cb0c31096c1ec5380731d7e9061f13de8bbf42101a56784d1e5bc  dist/eggapp-0.1.0-cp311-abi3-manylinux_2_34_x86_64.whl
9c69b7bc4a0d6e0b5c771670be31ccb589ccda0b4e332b7ac84fea046b60d427  dist-ft/eggapp-0.1.0-cp314-cp314t-manylinux_2_34_x86_64.whl
c47485923a2686b98466741c6f140fffa1c12736c4d99b690ef36eefb477e4c4  Cargo.lock

# M1b+ response completion qualification — 2026-12-28

Restored immutable M1b archive SHA-256
`16370287817e63cf5ad18fca656bcc51b658e5095259dbd8f15b1cb774953d6e`.
Rust 1.89.0, same exact lock, EggServe 0.5.3/primitives 0.2.5. No upstream
or dependency change. Baseline installed CPython 3.12.16 M1b failed all
three deterministic Starlette BackgroundTask cases: buffered response
headers blocked pending application return; chunked terminal frame blocked;
known-length complete body arrived but background did not finish. A later
wire-completion test also exposed retained admission after a late app
exception (next request received 503). The corrected installed wheels
pass 24/24 on both CPython 3.12.16 and 3.14.11t Linux x86-64. GIL remains
disabled before/after extension and during framework requests on 3.14t.
Rust fmt and locked check passed.

New exact real-socket witnesses:
- Starlette Response and StreamingResponse (chunked and explicit known
  length) complete their HTTP framing on an open connection before a
  latch-blocked BackgroundTask is released; callback completes exactly
  once, another request is rejected at capacity with 503 until cleanup,
  then normal response 200.
- Pending and later receive calls get http.disconnect after final body
  independently of the native peer-abort cancellation signal. Application
  exception after final body does not inject another response; same
  keepalive connection receives next request's correct 200.
- Known-length early peer abort before the declared payload is complete
  still cancels and recovers capacity. Declared-length excess is rejected
  without sending extra bytes or a second response.
- A saved ASGI send closure cannot keep the application permit alive
  beyond task exit; later sends fail. Existing 17 tests, including
  cancellation-resistant cleanup and truncation after pre-terminal
  producer failure, remain green.

The final ASGI body accepts completion independently of application exit.
Native known-length exhaustion means the exact payload was handed to
the canonical transport, not a receipt acknowledgement from the peer.
Native accepted-byte accounting detects declared-length mismatch; the
transport still owns framing. Explicit application permit release after
awaited coroutine cleanup avoids traceback/captured callback GC delays.
A separate background-work timeout, verified long-lived streaming idle
and shutdown behavior, request-body streaming and ASGI lifespan remain
open. App count is bounded; uncooperative Python cannot be forcibly
stopped in-process. No macOS/Windows or parallel/free-thread scaling claim,
no package publish or remote changes.

M1b+ local wheel and lock SHA-256s (not published):
c27ffa1b574420ddea3b959fa2e4f21a749caaa58e25db8f52dfba11abe8dd5e  dist/eggapp-0.1.0-cp311-abi3-manylinux_2_34_x86_64.whl
dfe5577ab166bf23df172ffb03f33a6645fbc9f78f71eb0cc74031551c7cb21c  dist-ft/eggapp-0.1.0-cp314-cp314t-manylinux_2_34_x86_64.whl
c47485923a2686b98466741c6f140fffa1c12736c4d99b690ef36eefb477e4c4  Cargo.lock

# M1c request streaming qualification — 2026-12-28

Restored immutable M1b+ archive SHA-256
`614e2dae29bb86696cda5dfc87b9dcf509eb41f074860b9ed45c4f6df31490a1`.
Rust 1.89.0, same pinned registry EggServe 0.5.3 / primitives 0.2.5 and
unchanged lock. Local fresh Linux x86-64 debug wheels built using maturin
1.14.1, installed on CPython 3.12.16 and CPython 3.14.11t; **32/32 passed
in each**. GIL stayed disabled before/after native import, FastAPI and
Starlette imports, and actual framework requests in free-threaded Python.
Rust fmt and locked check passed.

Eight new real-socket witnesses:
- A partial Content-Length upload delivers its first 17 bytes before the
  client sends the remainder; 192 KiB + 17 bytes are exact, events <=64 KiB,
  and one terminal empty event follows verified EOF.
- Expect: 100-continue sent without payload: immediate application 403
  without polling the body emits no 100 response and closes the connection.
  Positive control: no 100 before the app requests a body; actual read
  demand sends 100, then accepts exact uploaded bytes and responds 200.
- A fully consumed chunked upload delivers exact contents and terminal EOF;
  the next request on the same keep-alive socket receives 200.
- A chunked input exceeding 1 MiB returns 413, does not deliver more than
  limit and does not fabricate terminal success; existing declared-length
  413-before-dispatch witness retained.
- Canceling a pending ASGI receive preserves the read for the next receive:
  no byte loss or additional demand. Incomplete upload peer abort ends
  app ownership without successful EOF, with capacity recovery.
- An early 403 interrupts a pending request read even when the client has
  not sent the declared body; the app gets http.disconnect and the
  connection closes safely.
- All 24 prior checks remain green; updated the prior buffered POST
  assertion to aggregate stream events rather than requiring one event.

The canonical runtime owns framing, decoded cumulative body limit and
abandoned/failed body connection disposition. Rust reads only on demand;
one pending message and one canonical frame remainder may be retained,
with individual Python chunks <=64 KiB. Short PyO3 blocking callbacks
enqueue owning-loop futures, never wait on network I/O. This is not an
absolute process memory cap; TCP/socket buffers and app-owned payloads
are separate. No full-duplex reading after response commitment, no
trailers exposed to ASGI, no slow-upload soak or independent deadline
qualification, no lifespan or multi-loop scale claim yet. No Mac/Windows
native qualification, upstream edits, publication, or remote changes.

M1c exact local wheel and lock SHA-256s (not published):
65aa0ab84b80dc7421f39c6db7043df8c3ab8ca905136f6674622458088d3cd6  dist/eggapp-0.1.0-cp311-abi3-manylinux_2_34_x86_64.whl
0703c0f7d6013517fab9a52f1c5eab238e009723481b46a49385ced246deed9c  dist-ft/eggapp-0.1.0-cp314-cp314t-manylinux_2_34_x86_64.whl
c47485923a2686b98466741c6f140fffa1c12736c4d99b690ef36eefb477e4c4  Cargo.lock

# M2a ASGI lifespan qualification — 2026-12-28

Restored immutable M1c archive SHA-256
`d53a710b017b679ed654ef6d2e58ce78803710f82443759416da260078e2efa5`.
Rust 1.89.0, same registry EggServe 0.5.3 / primitives 0.2.5, unchanged
Cargo.lock and Rust implementation. Fresh local Linux x86-64 debug
wheels with maturin 1.14.1 installed on CPython 3.12.16 and 3.14.11t.
**44/44 tests passed in each**; GIL disabled before/after extension and
framework imports and after actual framework requests on free-threaded
Python. Rust fmt/check --locked green.

Twelve new tests (with failure-mode subcases):
- Startup latch blocks actual socket bind, and HTTP readiness is exposed
  only after startup completion. Lifespan and HTTP handlers share the
  serving loop; shallow state copies isolate top-level request mutation,
  while intentionally shared objects remain shared. Shutdown runs once,
  only after listener closure, with concurrent callers and cancellation
  of one caller not interrupting the shared shutdown task.
- Auto legacy fallback on exception with discarded partial state; off
  bypasses lifespan completely; on rejects missing startup acknowledgement.
  Explicit startup.failed rejects startup in both active modes and never
  binds. Startup completion immediately followed by lifespan exit is
  rejected rather than treated as unsupported.
- Startup timeout and caller cancellation cancel the cooperative lifespan
  application without listener creation. Occupied-port native bind
  failure after successful startup still sends shutdown.
- Explicit shutdown.failed, timeout, exit without acknowledgement and
  completion followed by a hung task all fail shutdown explicitly. A
  running lifespan that exits unexpectedly causes native service drain;
  later caller observes the lifecycle error.
- Cancellation-resistant HTTP cleanup prevents normal lifespan shutdown;
  the caller sees a bounded drain error, then can retry after release.
- Direct Starlette and FastAPI lifespan context managers yield state
  visible to actual requests, with exact single startup/shutdown.
- Invalid mode, non-positive/non-finite timeout and boolean timeout
  rejected. Existing 32 HTTP tests retained, explicitly using lifespan=off
  for fixtures that intentionally implement only HTTP; real FastAPI
  default-auto tests kept enabled.

Scope is still one application event loop, no actual multi-loop or
parallel-GIL-free execution benchmark. Timeouts/cancellation are cooperative;
a non-yielding or cancellation-resistant lifespan can still require a
process supervisor. No public exposure, Mac/Windows proof, WSGI/RSGI,
WebSockets, H2/H3/TLS, full-duplex request after response start or full
ASGI conformance claim. Official protocol:
https://asgi.readthedocs.io/en/latest/specs/lifespan.html

M2a exact local wheel and lock SHA-256s (not published):
e310148ee416d2bc0d4cc81ea2ea293d6f76f3d04ebd97de04ab69807dd12592  dist/eggapp-0.1.0-cp311-abi3-manylinux_2_34_x86_64.whl
7f689f8336acc5c70bdf04005fb3c8e2a642f0d3040e4c3c94c611a3ba6b1296  dist-ft/eggapp-0.1.0-cp314-cp314t-manylinux_2_34_x86_64.whl
c47485923a2686b98466741c6f140fffa1c12736c4d99b690ef36eefb477e4c4  Cargo.lock

# M2b multiple serving-loop qualification — 2026-12-28

Restored immutable M2a source SHA-256
`c7843b2243a905954d3ec8db07a589914ceb69dbbe29357d735cdc48bc5c7cd5`.
Same registry crates, unchanged Rust source and Cargo.lock. Final freshly
built and installed Linux x86-64 debug wheels using Rust 1.89.0 and
maturin 1.14.1, CPython 3.12.16 and 3.14.11t: **56/56 tests passed on each**.
Rust formatting and locked compile passed. GIL remained disabled before
and after importing EggApp, FastAPI and Starlette, and through requests.

Twelve additional installed-wheel tests:
- One listener, two independent Python loops/threads, app factory executed
  on the serving loop. Both lifespans complete before binding; per-loop
  state remains independent with shallow HTTP copies; both shut down once.
- Actual two simultaneous requests in a two-slot global admission budget;
  third receives 503, subsequent request succeeds after release.
- Two simultaneous distinct 204,800-byte uploads on separate serving
  threads, exact streamed response bytes with a declared response length.
- Concurrent shutdown callers share cleanup despite cancellation of one.
- Partial startup failure cleans already-ready workers, and native bind
  failure cleans both. Cancellation during startup drains both threads.
- Unexpected lifespan exit closes listener and reports failure.
- Cancellation-resistant HTTP cleanup retains the servicing worker's
  lifespan state; shutdown reports a bounded error and retry succeeds.
- Actual FastAPI factory per worker, same-thread lifespan/request state
  and independent request counts. Invalid global capacity/worker/host/port
  options rejected.
- Pure Python CPU witness: two real concurrent requests, each consuming
  0.30 seconds of thread CPU work after a barrier. On this local host
  (9 logical CPUs in process affinity), ordinary CPython 3.12.16:
  0.601 seconds summed thread CPU / 0.599 seconds elapsed = 1.004.
  CPython 3.14.11t: 0.600 seconds CPU / 0.300 seconds elapsed = 2.000,
  GIL disabled. This establishes actual overlap for this two-thread
  micro-witness; not a production throughput or universal speedup claim.

The default single-loop Server and all 44 previous tests remain intact.
The new opt-in ThreadedServer uses one global native semaphore and does
not queue a second unbounded work list. Per-worker load counters cover
queued/running tasks; ties rotate. A non-cooperative Python loop cannot be
force-killed; failed drain keeps the thread available for a later retry.
Threaded serving remains experimental and loopback-only. No production
soak, Mac/Windows run, WSGI/RSGI, WebSocket, H2/H3/TLS, process supervisor,
or full ASGI conformance claim. The draft CI now selects documented
macos-26 and explicitly checks ARM64; no remote run was executed.

M2b exact local wheel and lock SHA-256s (not published):
fe041e414202b6f6e1a17d34a6ab177b5ba91294368c7a9404ceae7c6f1f7db2  dist/eggapp-0.1.0-cp311-abi3-manylinux_2_34_x86_64.whl
26162333f83d4d30daa4926134f1f4837c789a2cc33b49bca54a211a6535339b  dist-ft/eggapp-0.1.0-cp314-cp314t-manylinux_2_34_x86_64.whl
c47485923a2686b98466741c6f140fffa1c12736c4d99b690ef36eefb477e4c4  Cargo.lock

## EggDrop M2b renamed baseline — 2026-12-29

Restored the exact M2b source archive (SHA-256
34ee88937c80bcbe939ba6cda260ebe37652626e0b9af49d90ad7fd423f009b5).
Renamed the Rust package, Python distribution and import namespace, native
module path, thread labels, examples and tests. The project now uses
Apache-2.0 with LICENSE and NOTICE included in both wheels; installed metadata
asserts License-Expression and the two License-File entries. No underlying
dependency versions or runtime logic changed.

Fresh Linux x86-64 installed debug wheels with Rust 1.89.0, maturin 1.14.1:
CPython 3.12.16 and CPython 3.14.11t each passed all 56 real loopback tests.
Rust fmt and locked check passed. Free-threaded GIL remains disabled before
and after EggDrop, FastAPI and Starlette imports and during requests.
CPU overlap witness: ordinary Python 0.600s total thread CPU / 0.597s wall
(1.006), free-threaded 0.600s / 0.300s (1.999), nine available logical CPUs.
This is a parallelism witness, not a general benchmark.

```text
d35fbf9597dcc5ddc1591ce5aae3f413805df5ef41edd6c37f9f4c43092db24e  dist/eggdrop-0.1.0-cp311-abi3-manylinux_2_34_x86_64.whl
49d0bc8bbcff415b963f5495ff4b191162cf4dbd52651033eb6e8c97dc8d1de5  dist-ft/eggdrop-0.1.0-cp314-cp314t-manylinux_2_34_x86_64.whl
9b94a378b1b4d390b69069136188ace66ed4295aceec3cc57099c4e60411a470  Cargo.lock
```

Remote Linux/macOS/Windows installed qualification is provided by CI;
results are pending. This is not a public deployment or package release.

## M2c — bounded WSGI, HEAD representation, cleanup retry (2026-12-29)

The renamed M2b baseline (main 70378d4d12df9c7052aba3d1ca8a38ce65818737)
passed all six jobs in the [native installed matrix](https://github.com/eggstack/eggdrop/actions/runs/52418915861):
Linux x86-64, macOS arm64 with actual architecture assertion, Windows x86-64,
ordinary CPython 3.12 and free-threaded 3.14. Free-threaded CPU overlap
witness ratios were respectively 1.999, 1.991 and 2.005, 56 tests per job.

M2c retains the shared native listener and ownership semaphore. The WSGI
blocking lane uses exactly the same number of worker threads and admission
slots. It supports demand-driven binary reads, CGI metadata, bounded output,
write/iterable order, delayed header commitment, exc_info, iterator close,
cooperative disconnect and drain. Flask 3.1.3 / Werkzeug 3.1.9, pinned
transitive framework dependencies, and stdlib wsgiref validator are actual
installed-wheel witnesses, not mocks. Test framework dependencies only;
no new Rust dependencies or changes to the dependency lock.

Two real shared-boundary failures surfaced during qualification: Flask HEAD
lost representation length because the native buffered body was empty;
and shutdown retry after delayed cleanup had exited replayed the previous
drain error. HEAD now uses EggServe's canonical HEAD-only EmptyWithLength
with a native request-method guard. A 1 TiB representation length is
verified on the wire without fabricating payload. Duplicate HEAD length
fails closed. Repeated owner cancellation shields app cleanup until it
returns, with explicit permit release; typed drain timeout allows retry
even after tasks have exited. The ordinary ASGI tests remain intact.

Fresh local Linux x86-64 installed debug wheels, Rust 1.89.0, maturin 1.14.1:
**75/75 tests** each CPython 3.12.16 and CPython 3.14.11t. All 56 baseline
tests retained, 18 new WSGI and one shared HEAD regression. Actual wire
witnesses include known/chunked 204800-byte Flask upload echo, demand before
100 Continue, early rejection, empty yield vs empty write, pre/post
commit exception, write/iter/close order, body overflow not falsified as
EOF, stalled reader, peer disconnect, retained slot while close blocks,
two-worker saturation/recovery, uncooperative shutdown and successful
retry, worker-raised SystemExit containment, and actual HEAD/GET framing.
GIL remains disabled before/after EggDrop, FastAPI, Starlette, Flask and
Werkzeug imports and actual requests. WSGI two-thread CPU overlap ordinary
0.501s / 0.499s = 1.004, free-threaded 0.501s / 0.250s = 2.000. This is a
local parallelism witness, not a general throughput benchmark.
Rust fmt/check --locked, installed license metadata and diff checks passed.

```text
eaa3a33c86c72af5a922ca590df8b34042321dac497a4b8595eef005ee8d0985  dist/eggdrop-0.1.0-cp311-abi3-manylinux_2_34_x86_64.whl
419d16236f11e42dea7a1e0c23f3946a5eca0d704bfe61331592e4794690c7e7  dist-ft/eggdrop-0.1.0-cp314-cp314t-manylinux_2_34_x86_64.whl
9b94a378b1b4d390b69069136188ace66ed4295aceec3cc57099c4e60411a470  Cargo.lock
```

M2c remote native qualification pending; this is a bounded WSGI 1.0
prototype, not exhaustive PEP 3333 conformance. No TLS/H2/H3/WebSocket,
RSGI, public deployment or registry publication. Canonical reason
phrases/framing and buffered HEAD/body-forbidden completion remain.

## M2c native platform results

PR #1 (7857a9d2c620e9390b7869fe9004f9bfbb6362e3) passed all six native
installed jobs in [run 52422934551](https://github.com/eggstack/eggdrop/actions/runs/52422934551).
It merged at c886a24410772a4162b0e50ffa545875c5432377; [post-merge CI](https://github.com/eggstack/eggdrop/actions/runs/52459120726)
also passed all six jobs (Linux, Apple Silicon, Windows; Python 3.12 and 3.14t).
No registry publication or public deployment.

## User documentation and source-style pass (2026-12-29)

Based on merged WSGI main c886a24410772a4162b0e50ffa545875c5432377.
The README and user guides now distinguish usage from development plans;
prior qualification records are retained here, and development milestones
are in plans/roadmap.md. Source comment changes retain non-obvious ownership,
framing and cancellation invariants; no protocol behavior or dependencies
changed (two unsupported-operation error descriptions were clarified).

Fresh local Linux installed debug wheels (Rust1.89.0, maturin1.14.1,
CPython3.12.16 and CPython3.14.11t) passed all **79/79 tests each**.
The four actual example tests start the plain ASGI, FastAPI, threaded
FastAPI and Flask servers on random loopback ports; assert GET and
FastAPI JSON POST and Flask chunked body echo. All 75 preceding tests
remain. GIL stays disabled before/after EggDrop and framework imports
on the free-threaded build. Rust format/check locked, source comment style
and user-facing relative Markdown links passed. Native platform CI pending.

```text
a0e819fb379377f46d83e6f2fad810aa970d5b4e800e6ae56964ace104ce35f7  dist/eggdrop-0.1.0-cp311-abi3-manylinux_2_34_x86_64.whl
591c27af5edce2579e811a0a7f5356e733586b71fe97a6b78bdc4cc656df034c  dist-ft/eggdrop-0.1.0-cp314-cp314t-manylinux_2_34_x86_64.whl
9b94a378b1b4d390b69069136188ace66ed4295aceec3cc57099c4e60411a470  Cargo.lock
```

## Stable RSGI 1.6 HTTP adapter (2026-12-29)

Pinned reference: Granian 2.8.10, [RSGI 1.6 specification](https://github.com/emmett-framework/granian/blob/1dea08ec6331c17fbbc6ef6c4a4b92847878fc98/docs/spec/RSGI.md).
This is not the unreleased RSGI 2.0 interface. The installed Granian
reference runs the same application for HTTP metadata, request body,
duplicate headers, streaming, and file/range comparisons.

Fresh installed Linux x86-64 debug wheels (Rust 1.89.0, maturin 1.14.1):
**96/96 tests** each on CPython 3.12.16 and CPython 3.14.11t. All 79
previous tests retained; sixteen new RSGI tests and one runnable
example test. Actual loopback connections verify demand-driven uploads,
streaming and backpressure, peer disconnect and cleanup, ownership of
admission slots after response commitment, body overflow, stopped-loop
initialization/teardown, partial startup failure, HEAD framing,
regular-file and exclusive range streaming, and pre/postcommit errors.
GIL remained disabled after EggDrop, Granian and framework imports and
during requests. Two CPU-bound requests show RSGI CPU/wall ratios
0.996 (ordinary) and 2.000 (free-threaded); WSGI 1.014 and 1.997;
ASGI 1.002 and 1.982. These are parallelism witnesses, not throughput
benchmarks. Native macOS and Windows qualification pending.

```text
d1275cbe981c905854143ad94fc648e39fc48bdc5336e63c0c49bf4a51b83718  dist/eggdrop-0.1.0-cp311-abi3-manylinux_2_34_x86_64.whl
600f6ebc1c30cab80b357be0e46cde77a84047a351cef92cef84e9d56a20f097  dist-ft/eggdrop-0.1.0-cp314-cp314t-manylinux_2_34_x86_64.whl
b82c58980c33efb4aaa5e121f5cf5c024e024aa2c4c08accea97b623b630eebb  Cargo.lock
```

HTTP/1.1 loopback only; no WebSocket, full-duplex request/response,
RSGI 2.0, TLS/H2/H3, public deployment or publication. File paths must
be application-controlled; no automatic static-root confinement.

## WSGI framework and reference-server qualification (2026-12-29)

No EggDrop executable or Rust dependency changes from the RSGI HTTP
candidate. Pinned Django 6.1.4, asgiref 3.14.0 and sqlparse 0.6.1
(and Windows tzdata 2026.6) are example/test-only dependencies. The
same installed wheels recorded above passed **100/100 tests** on both
Linux CPython 3.12.16 and 3.14.11t. Four additional tests cover the
actual Django WSGI application (known-length 204800-byte binary POST,
streaming and duplicate Set-Cookie headers, first chunk before
application completion and iterator close), two concurrent Django
CPU-bound views on distinct worker threads, and the same portable
WSGI app on the stdlib wsgiref server and EggDrop (metadata, byte
upload, duplicate cookies, and write/iterator ordering).

All application-framework imports and requests preserved the disabled
GIL on the free-threaded interpreter. CPU/wall witnesses (ordinary,
free-threaded): Django WSGI 0.966/1.996, plain WSGI 0.997/1.997,
RSGI 1.009/1.994, ASGI 1.009/1.997. Not throughput benchmarks.
The Django example uses known-length rather than chunked uploads
because Django's WSGI request wrapper uses Content-Length.
Native platform results pending. This is not a claim of exhaustive
WSGI conformance or production Django deployment readiness.

## ASGI HTTP/1.1 WebSocket transport (2026-12-29)

Built on exact published EggServe 0.5.3 TunnelCapability / TunnelIo:
runtime-owned HTTP transition and transport admission, no replacement
listener or HTTP parser. Native Tungstenite 0.30.0 / tokio-tungstenite
0.30.0 (no TLS/provider features) handle framing, masking, fragmentation,
UTF-8 and control messages. One shared application permit lasts through
Python cleanup; tunnel ownership remains native until transport closure.
Independent native read/write halves, one pending inbound message and
one queued write, 1 MiB frame/message limits and bounded write deadline.
No extension negotiation. WebSocket scope uses ASGI 2.5; HTTP scope
continues to use its existing 2.3 contract.

Fresh installed Linux x86-64 debug wheels with Rust 1.89.0 and maturin
1.14.1: CPython 3.12.16 passed 113/113 in full discovery plus the
new WSGI early-output regression separately (114 distinct tests);
CPython 3.14.11t passed 114/114 in full discovery. The twelve WebSocket
tests exercise actual HTTP upgrade/read-ahead, handshake/key/version
denial and application denial, cookies/subprotocol, fragmented text,
binary, ping/pong, close code/reason, malformed frames and 1 MiB limit,
write backpressure with concurrent inbound progress, peer loss,
capacity retention/recovery, live shutdown, real Starlette and two
worker loops, application exception, WSGI/RSGI isolation and runnable
example. Two CPU-bound WebSocket requests on distinct workers show
CPU/wall 1.005 ordinary vs 1.999 free-threaded, with GIL disabled on
the latter. This is a parallelism witness, not a throughput benchmark.
All prior RSGI, WSGI, Django, ASGI, streaming, lifecycle and platform
regression tests retained.

The first integrated run intermittently exposed an existing ASGI
stream/disconnect race: an early committed response closes native upload
demand, previously reported as immediate peer disconnect, causing
Starlette to cancel the response mid-stream. The new deterministic
wire test reproduced missing second chunk before the fix. Native
abandoned-input notification is now distinct from connection loss;
ASGI waits until response completion or real disconnect, while WSGI
and RSGI preserve interrupted-input errors. Existing slow-reader
assertions retained; the test socket uses an explicit small receive
buffer before connect, avoiding variable kernel receive-window growth.
No HTTP full-duplex claim.

Cargo lock adds 21 package entries; all prior versions and checksums
unchanged. Metadata confirms the added crates' declared Rust MSRV <=
1.85 and available MIT/Apache-2.0 license choices (r-efi also offers
LGPL-2.1-or-later). Checked new locked versions against RustSec
advisory-db a55cc7fefab101e5223852f9110e3f61692a139b: historical
chacha20, rand, rand_core and tungstenite advisories' patched ranges
cover the selected versions; no advisory found for the other added
packages in that snapshot. This is a scoped new-dependency review,
not a full security audit or release license-bundle gate. SHA-1 is used
only for the RFC 6455 handshake accept derivation.

```text
17edb400164cd380472403f786d7f1011f93b408695fbe0a4bcbff096bc0bc3e  Cargo.lock
b2a9bd9bcec1ccf1245bedd67e161fa7bfbccf6c1bfda31e6a30438dec3c1739  dist/eggdrop-0.1.0-cp311-abi3-manylinux_2_34_x86_64.whl
8f757e07f05d86fe377ffe822eadb016a4960ece72d7d0b559948b53e9844fbd  dist-ft/eggdrop-0.1.0-cp314-cp314t-manylinux_2_34_x86_64.whl
```

Native macOS/Windows results for this candidate pending. Loopback only;
no RSGI WebSocket, permessage-deflate, denial-response extension,
guaranteed shutdown close frame, TLS/H2/H3, public exposure or
publication. Application owns Origin and authentication policy.

## ASGI HTTP duplex qualification (2026-12-29)

Using registry EggServe 0.5.3 and primitives 0.2.5 with their exact
Cargo.lock checksums, the native bridge transfers the demand-driven request
reader to a single async continuation after ASGI streaming response
commitment. The pending callback and frame remainder survive the transfer.
Application stream termination, native request cancellation, reader EOF or
failure stops the continuation. EggServe tracks delegated body ownership and
the remaining body-read deadline; its HTTP framing governs connection reuse.
No upstream changes or new dependencies. WSGI/RSGI and buffered responses
retain their original early abandonment contract.

Live H1 socket tests send only part of a fixed or chunked upload, receive
the first response chunk, send the rest, read the correct final response and
reuse the connection. They cover a pending receive at commitment, threaded
ASGI, streaming rejection without 100 Continue, overflow after response
commitment (truncated response without a second status or successful upload
EOF), peer loss with cleanup retaining the admission slot, and a runnable
duplex echo example. On the prior WebSocket candidate four of five initial
duplex tests timed out; all five passed after the bridge change. An existing
empty-body monitor now consumes the normal empty request event before
waiting for disconnect. Known-length underflow has separate deterministic
post-wire-commit and immediate failure tests: an immediate close may
discard unsent bytes but cannot pad the payload or send a second status.

- Linux x86_64, Rust 1.89.0, maturin 1.14.1, ordinary CPython 3.12.16:
  installed wheel 122/122 tests.
- Linux x86_64, free-threaded CPython 3.14.11t: installed wheel 122/122
  tests; GIL disabled after framework imports and actual requests.
- Two-thread CPU/wall witnesses on free-threaded Python: ASGI 1.984,
  RSGI 1.999, WSGI 2.000, Django 2.000 and WebSocket 1.997. These are
  compute-overlap witnesses, not throughput benchmarks.
- Cargo fmt/check --locked, source comment guard and diff check passed.
- Cargo.lock SHA256:
  `17edb400164cd380472403f786d7f1011f93b408695fbe0a4bcbff096bc0bc3e`.
- Wheel SHA256 ordinary:
  `169e9ce5b7a59d1d15ac2c39dbf843ebeb8f778f0cd778b4fa93392aac3f9cba`;
  free-threaded:
  `77442ccb6aec77efa3c6c76886e317a84e40bbc37c421302b9ff6cfadd6402ff`.

The Linux results do not establish the new candidate's macOS or Windows
coverage. No public deployment, response trailers, TLS/H2/H3, RSGI
WebSocket or WSGI/RSGI full-duplex claim.

## RSGI 1.6 WebSocket qualification — 2026-12-29

Base: merged main `a3416c5b4c022a148f6c75d0f4f567238a9bd1a9` (tree
`c02a70339d52fc7d32e5b9f00c84c4e697de7187`). Stable reference Granian 2.8.10,
[RSGI 1.6 specification at its exact tag](https://github.com/emmett-framework/granian/blob/1dea08ec6331c17fbbc6ef6c4a4b92847878fc98/docs/spec/RSGI.md).
The same pinned EggServe 0.5.3 listener/service/tunnel contract and native
bounded tungstenite transport are reused; no upstream, dependency or lock
change. WebSocket routing and ASGI-only HTTP full-duplex are separate flags;
WSGI remains HTTP-only and RSGI retains HTTP upload abandonment.

The independent installed Granian server and the exact EggDrop wheel ran the
same RSGI callable against real HTTP/1.1 WebSocket clients. The differential
matched scope (`proto=ws`, HTTP scheme/method, decoded path, raw query,
duplicate string headers, HTTP version), HTTP 401 and implicit 403 empty
denials, handshake key and absent subprotocol selection, fragmentation,
ping/pong, exact text and binary messages, and empty WebSocket close frame.
After acceptance `close(status)` does not interpret the HTTP status as a
WebSocket close code. A stock Granian probe also produced kind 0 and
`data=None` on actual peer Close, then raised ProtocolClosed on another read.

Ten new tests include ordered data-before-Close, cancelled receive preserving
one demand, same-direction overlap rejection, shared HTTP/WS admission
through cancellation-resistant cleanup, peer loss and shutdown, invalid
handshake/frame/UTF-8 and oversized-message refusal, sanitized before/after
accept failure, synchronous close before app cleanup, receive while the
native write path is demonstrably backpressured, HTTP early streamed refusal
without 100 Continue, actual worker CPU concurrency and a runnable example.
One native read delivery is acknowledged on the scheduling side before
reading the next frame; no blocking worker waits for application I/O. Existing
ASGI wire semantics and error frames are preserved. Native callbacks only
enqueue on the owning loop; accepted send does not establish peer receipt.

Qualification included two timing-only failures in the pre-existing HTTP
slow-reader fixtures: first full free-threaded suite 131/132 (WSGI fixed
samples 47 then 66), preconnect 8192-byte receive window alone still allowed
26 then 51 while filling kernel buffers, and a later full ordinary suite
131/132 (RSGI fixed samples 46 then 53). The corrected shared test fixture
sets the small receive window before connection and requires a continuous
750ms measured monotonic no-progress interval within 5s, while the producer
is alive and below its 32 MiB total. It also checks 503 at admission and real
abort/cleanup/recovery. Shared worker counters are synchronized. No WSGI/HTTP
production mitigation or dropped assertion. The three adapter-specific
fixture tests passed three serial repetitions on each interpreter (18 test
executions), and the RSGI WebSocket concurrent-read test applies the same
stall proof while the client sends another frame.

Fresh exact installed Linux x86_64 debug wheels, verified Rust 1.89.0
components (official manifest/package SHA-256), maturin 1.14.1, CPython
3.12.16 and 3.14.11t: **132/132 on each interpreter** (final complete suites,
34.415s and 37.696s respectively). All seven Python package files in both
wheels match source bytes. Free-threaded runtime verified GIL disabled
before/after extension and pinned framework imports and within real
requests, including Granian. RSGI WebSocket CPU/wall witness:
ordinary 0.500/0.496s = 1.008; free-threaded 0.500/0.266s = 1.881
(two distinct workers, genuine overlapping CPU work, not throughput).
Retained free-threaded witnesses RSGI HTTP 1.931, ASGI HTTP 1.948, ASGI
WebSocket 1.916, WSGI 1.998, Django 1.909. Formatting, locked build,
license expression, source comment and diff checks passed.

SHA-256 (not published):

```
ordinary wheel 4731b87d88b1153ff3bf83bbe7953117836a99c101abbddc520ce861b4892e06
free-threaded wheel cb73235b8a3f4f1e22c1260ef6968a95e1854426f7ebe25db9c4f71dba348586
Cargo.lock 17edb400164cd380472403f786d7f1011f93b408695fbe0a4bcbff096bc0bc3e
```

No claim of cross-platform native test results for this new candidate until
its ordinary CI completes. The RSGI stable accept method cannot negotiate
subprotocols or custom response headers, and its transport does not expose
extension negotiation or custom close codes. HTTP/2, HTTP/3, TLS, public
bind, multiprocess supervision, complete protocol conformance and
production/load qualification remain open. Loopback-only; no publication.

## Shared listener limit configuration (2026-12-29)

Base: RSGI WebSocket candidate `12816c9c233317373549b081fe253949ad4ead8c`,
tree `84c3b38bdca295c2104db566eb60591d247e81e0`. Tested source tree
before this evidence note: `75aeed51e136d937ac15773104274fe961c6da2c`.
The lockfile is unchanged. The registry EggServe 0.5.3 and primitives 0.2.5
remain the transport authority. No public bind or upstream changes.

The immutable `Limits` object configures native connection admission,
request header count/bytes, cumulative request body, application response
head/buffer, WebSocket message/frame caps, header and body read deadlines,
handler deadline, and HTTP/WS write deadlines. Existing application permits
remain tied to application cleanup rather than wire completion. All
constructors use the same validated settings; omitted settings preserve
the original defaults. A forged configuration with invalid limits fails
at the native boundary before a bind. No additional queues, scheduling
domains, or unbounded response buffers are introduced.

Loopback evidence:
- Connection cap of one closes an additional accepted TCP socket while the
  admitted app remains active; after release, a new request returns 200.
- All four server constructors accept a 256-byte body at the configured
  ceiling and return 413 for 257 bytes in both fixed-length and chunked
  requests. Request header count and byte excess return 431. Application
  response head excess returns sanitized 500; ASGI/RSGI buffered response
  excess does not commit a partial 200. WSGI streaming is intentionally
  not limited by the buffered-response ceiling.
- A configured 0.75 s precommit handler deadline returns 504. Incomplete
  headers close the socket without a response; incomplete body consumption
  returns 504 under a separate body deadline. The next request succeeds.
- A 256-byte WebSocket frame/message ceiling is verified for ASGI single/
  threaded and RSGI; 257-byte messages, including fragmentation across
  individually allowed frames, receive close 1009. Oversized application
  sends fail before enqueue, while exactly bounded sends succeed.
- Actual HTTP and ASGI/RSGI WebSocket slow-reader tests use a small preconnect
  receive window, sustained observed producer plateau and a configured 2 s
  write budget. Applications stop before the entire payload is sent, with
  the peer still open. The normal HTTP route remains reachable.
- The documented example is exercised via its actual server factory, with
  successful local response and native 413 for an oversized body.

Clean restored Linux x86_64 workspace after a transient executor reset:
official Rust 1.89.0 channel manifest and all four downloaded component
hashes verified, maturin 1.14.1, pinned CPython 3.12.16 ordinary and
3.14.11t free-threaded. Cargo source fetch used the unchanged lock;
both wheels subsequently built locked and offline. All eight package
Python files in each wheel are byte-identical to source. Apache-2.0
license metadata includes LICENSE and NOTICE. Formatting, source-comment
style, and Git whitespace checks passed.

| Installed wheel suite | Result | Duration |
|---|---:|---:|
| CPython 3.12.16 | 143/143 | 53.227 s |
| CPython 3.14.11t | 143/143 | 52.934 s |

The 143 tests comprise all 132 retained tests plus ten configurable limit
wire/validation tests and the runnable limits example. Before the reset,
eight targeted ordinary tests passed; after restoration, all ten targeted
ordinary tests passed in 17.514 s and the complete suites above passed.
The incomplete pre-reset write-deadline test run is not counted.
The free-threaded interpreter retained a disabled GIL after imports of
EggDrop, FastAPI, Starlette, Flask, Werkzeug, Granian and Django, and after
the entire suite. CPU/wall ratios with real concurrent independent workers:
ASGI HTTP 1.638, ASGI WebSocket 1.958, RSGI HTTP 1.998, RSGI WebSocket
1.997, WSGI 1.668, Django WSGI 1.991; not a throughput benchmark or a
performance guarantee.

Artifact SHA256:
- ordinary wheel: `da0c2f4bbfab4af0f2a6d86adbe3ce34c0ee8e579eb9e57ee9471648e06ab994`
- free-threaded wheel: `516c3f6b547bdcade22546e7e6ad1e8a9403dafd10adb19bd32ccd515e734299`
- unchanged Cargo.lock: `17edb400164cd380472403f786d7f1011f93b408695fbe0a4bcbff096bc0bc3e`

### ASGI denial-response extension boundary

The [ASGI denial-response extension](https://asgi.readthedocs.io/en/latest/extensions.html#websocket-denial-response)
requires a final HTTP denial followed by connection close. Exact installed
RSGI WebSocket base on a real loopback upgrade request returned HTTP 401
with Content-Length: 0 and no Connection: close. A subsequent ordinary GET
on that same TCP connection returned 200 and the application payload.
This establishes that the ordinary native tunnel refusal does not itself
close the H1 connection. EggServe 0.5.3
`connection/pipeline.rs` routes an unaccepted tunnel through normal response
normalization. Primitives 0.2.5 `canonical/response.rs` strips hop-by-hop
headers; EggServe's `connection/lifecycle.rs` owns its private
close-after-response disposition. Application code cannot force correct
connection closure by injecting a framing header. A separate upstream
service-level close-after-response contract is needed, with tests for
the full denial body, header validity, bounded streaming, no upgrade, and
no second HTTP request on the refused connection. The ASGI extension is
not advertised or partially implemented here.

Remaining: exact native GitHub matrix for this candidate, broader protocol
and deployment qualification, process supervision, CLI and operational
metrics. No public deployment or package publication is implied.


## Foreground CLI candidate

This candidate adds installed module/console commands, explicit interfaces,
adapter-specific options, shared listener limit flags, and cooperative
foreground signal handling. It does not change public exposure or
introduce process restarting. Tests exercise real child processes,
application startup/shutdown, GIL state at import and actual requests,
invalid options before import, both entry points, and an uncooperative
WSGI worker which remains alive after a reported bounded shutdown failure.
The Windows fixture raises SIGINT inside the real child because hosted
runners may lack a shared console; this does not establish external
Windows console-signal delivery. POSIX tests send actual SIGINT/SIGTERM.

The cloud executor reset before the initial ordinary subprocess test run.
The earlier ordinary CLI wheel was built but does not establish the final
candidate's behavior. The source, tests and docs were reconstructed from
the retained patches and staged for native CI; no installed CLI test
results, final wheel hashes, or cross-platform qualification are claimed
until observed on the exact head. Prior 143-test installed evidence is for
the parent limits candidate, not this new CLI candidate.
