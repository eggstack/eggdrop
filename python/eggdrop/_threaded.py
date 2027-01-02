"""Opt-in multi-loop ASGI serving over one EggServe listener."""
import asyncio
import concurrent.futures
import contextlib
import ipaddress
import threading

from . import Server, _native
from ._limits import validate_limits
from ._listener import _UNSET, resolve_listener
from ._lifespan import Lifespan, validate_timeout
from ._proxy import proxy_dispatch, validate_proxy_policy
from ._shutdown import listener_serving, validate_grace_timeout, wait_for_grace


class _Worker:
    def __init__(self, supervisor, index):
        self.supervisor = supervisor
        self.owner = None
        self.loop = None
        self.ready = concurrent.futures.Future()
        self.thread = threading.Thread(
            target=self._thread_main, name=f"eggdrop-serving-{index}", daemon=True
        )
        self.load = 0  # supervisor's lock owns this counter
        self.startup_task = None
        self.drain_future = None
        self.stopping = False
        self._unexpected_stop = False

    def _thread_main(self):
        try:
            self.loop = asyncio.new_event_loop()
            asyncio.set_event_loop(self.loop)
        except BaseException as error:
            self.ready.set_exception(error)
            return
        self.ready.set_result(None)
        try:
            self.loop.run_forever()
            if not self.stopping:
                self._unexpected_stop = True
                self.supervisor._worker_failed()
                # Resume once so the owner can cancel tasks and shut down lifespan.
                self.loop.run_forever()
            self.loop.run_until_complete(self.loop.shutdown_asyncgens())
            self.loop.run_until_complete(self.loop.shutdown_default_executor())
        except BaseException:
            if not self.stopping:
                self.supervisor._worker_failed()
            raise
        finally:
            self.loop.close()

    async def start_application(self):
        self.startup_task = asyncio.current_task()
        try:
            config = self.supervisor
            app = config.app() if config.app_factory else config.app
            owner = self.owner = Server(
                app, lifespan=config.lifespan, lifespan_timeout=config.lifespan_timeout,
                limits=config.limits
            )
            owner._loop = asyncio.get_running_loop()
            await owner._start_lifespan()
            if owner._lifespan is not None:
                owner._lifespan.task.add_done_callback(self._lifespan_exited)
        finally:
            self.startup_task = None

    def _lifespan_exited(self, _task):
        if self.owner is not None and not self.owner._closing:
            self.supervisor._worker_failed()

    def schedule(self, scope, responder):
        task = None
        try:
            if self.owner is not None:
                task = self.owner._schedule(scope, responder)
            if task is not None:
                task.add_done_callback(lambda _: self.supervisor._release(self))
                return
        except Exception:
            pass
        # An abandoned callback still owns the native application permit.
        self.supervisor._reject(responder)
        self.supervisor._release(self)

    async def _drain(self):
        # Shutdown lifespan only after startup and application ownership end.
        starter = self.startup_task
        if starter is not None and not starter.done():
            starter.cancel()
            _, pending = await asyncio.wait({starter}, timeout=2)
            if pending:
                return False, RuntimeError("worker startup did not drain")
        error = None
        if self.owner is not None:
            self.owner._closing = True
            try:
                await self.owner._shutdown()
            except Exception as exc:
                error = exc
                if any(not task.done() for task in self.owner._tasks):
                    return False, error
        # Retain cancellation-resistant application and lifespan tasks.
        residual = asyncio.all_tasks() - {asyncio.current_task()}
        for task in residual:
            if not task.cancelling():
                task.cancel()
        if residual:
            _, pending = await asyncio.wait(residual, timeout=2)
            if pending:
                return False, RuntimeError("worker application tasks did not drain")
        return True, error

    async def stop(self):
        if not self.thread.is_alive():
            if self._unexpected_stop:
                raise RuntimeError("worker event loop stopped unexpectedly")
            return
        if not self.stopping:
            await asyncio.wait_for(asyncio.shield(asyncio.wrap_future(self.ready)), 2)
            if self.drain_future is None or self.drain_future.done():
                self.drain_future = asyncio.run_coroutine_threadsafe(self._drain(), self.loop)
            # A blocked loop must remain owned for shutdown retry.
            drained, error = await asyncio.wait_for(
                asyncio.shield(asyncio.wrap_future(self.drain_future)),
                self.supervisor.lifespan_timeout + 8,
            )
            if not drained:
                raise error
            self.stopping = True
            self.loop.call_soon_threadsafe(self.loop.stop)
        else:
            error = None
        await asyncio.to_thread(self.thread.join, 2)
        if self.thread.is_alive():
            raise RuntimeError("worker thread did not exit")
        if error is not None:
            raise error
        if self._unexpected_stop:
            raise RuntimeError("worker event loop stopped unexpectedly")


class ThreadedServer:
    """Multiple asyncio workers, one local listener and global app limit.

    The default callable is shared and must be safe for concurrent use.
    With app_factory=True, each worker calls a synchronous zero-argument
    factory on its own event loop to construct its independent ASGI app.
    """

    _websockets = True
    _http_duplex = True

    def __init__(self, app, *, workers=2, app_factory=False, host=_UNSET,
                 port=_UNSET, max_tasks=16, lifespan="auto", lifespan_timeout=10.0,
                 limits=None, listener=None, graceful_shutdown_timeout=0, proxy_policy=None):
        if not callable(app):
            raise TypeError("app must be callable")
        if type(max_tasks) is not int or not 1 <= max_tasks <= 256:
            raise ValueError("max_tasks must be between 1 and 256")
        if type(workers) is not int or not 1 <= workers <= min(32, max_tasks):
            raise ValueError("workers must be between 1 and min(32, max_tasks)")
        if lifespan not in ("auto", "on", "off"):
            raise ValueError("lifespan must be auto, on or off")
        host, port = resolve_listener(host, port, listener)
        if not isinstance(host, str) or not ipaddress.ip_address(host).is_loopback:
            raise ValueError("host must be a numeric loopback address")
        if type(port) is not int or not 0 <= port <= 65535:
            raise ValueError("port must be between 0 and 65535")
        self._proxy_policy = validate_proxy_policy(proxy_policy)
        self._limits = validate_limits(limits)
        self._graceful_shutdown_timeout = validate_grace_timeout(graceful_shutdown_timeout)
        self._grace_deadline = None
        self.app = app
        self.app_factory = bool(app_factory)
        self.workers = workers
        self.host = host
        self.port = port
        self._listener = listener
        self.max_tasks = max_tasks
        self.lifespan = lifespan
        self.lifespan_timeout = validate_timeout(lifespan_timeout)
        self._lock = threading.Lock()
        self._cursor = 0
        self._workers = []
        self._loop = None
        self._server = None
        self._starting = False
        self._closing = False
        self._failed = False
        self._shutdown_task = None

    @property
    def graceful_shutdown_timeout(self):
        return self._graceful_shutdown_timeout

    @property
    def limits(self):
        return self._limits

    @property
    def serving(self) -> bool:
        """Observe native listener and admission state, not application health."""
        with self._lock:
            native = self._server
            inactive = self._starting or self._closing or self._shutdown_task is not None
        return listener_serving(native, inactive)

    @property
    def admission(self) -> _native.AdmissionSnapshot:
        """Return a read-only snapshot of local application admission."""
        native = self._server
        if native is None:
            raise RuntimeError("server not started")
        return native.admission

    @property
    def address(self):
        if self._server is None:
            raise RuntimeError("server not started")
        return self._server.address

    def _create_worker(self, index):
        return _Worker(self, index)

    def _ready_timeout(self):
        return 5

    async def start(self):
        if self._loop is not None:
            raise RuntimeError("server cannot be started twice")
        self._loop = asyncio.get_running_loop()
        self._starting = True
        try:
            for index in range(self.workers):
                worker = self._create_worker(index)
                worker.thread.start()
                self._workers.append(worker)
            await asyncio.wait_for(asyncio.gather(*(
                asyncio.shield(asyncio.wrap_future(worker.ready))
                for worker in self._workers
            )), self._ready_timeout())
            # Construct ASGI state and primitives on the serving loop.
            starts = [
                asyncio.wrap_future(asyncio.run_coroutine_threadsafe(
                    worker.start_application(), worker.loop
                ))
                for worker in self._workers
            ]
            await asyncio.wait_for(asyncio.gather(*starts), self.lifespan_timeout + 2)
            with self._lock:
                if self._failed:
                    raise RuntimeError("worker lifespan exited during startup")
            self._server = _native.start_native(
                proxy_dispatch(self._proxy_policy, self._submit), self.host, self.port, self.max_tasks, self._websockets, self._http_duplex, self.limits, self._listener
            )
            with self._lock:
                if self._failed:
                    raise RuntimeError("worker lifespan exited during startup")
            return self
        except BaseException as primary:
            self._begin_shutdown()
            # Cancellation of a waiter must not cancel shared cleanup.
            try:
                await asyncio.shield(self._shutdown_task)
            except Exception as cleanup:
                primary.add_note(f"worker startup cleanup failed: {cleanup}")
            raise
        finally:
            self._starting = False

    def _worker_failed(self):
        with self._lock:
            self._failed = True
            self._closing = True
            native = self._server
            if native is not None:
                native.seal_admission()
        with contextlib.suppress(RuntimeError):
            self._loop.call_soon_threadsafe(self._handle_failure)

    def _handle_failure(self):
        if not self._starting:
            self._begin_shutdown()

    @staticmethod
    def _reject(responder):
        with contextlib.suppress(Exception):
            if not responder.closed:
                responder.fail()
        with contextlib.suppress(Exception):
            responder.release_app()

    def _release(self, worker):
        with self._lock:
            worker.load -= 1

    def _submit(self, scope, responder):
        # Native admission precedes least-loaded dispatch; no second queue.
        with self._lock:
            if not self._closing:
                n = len(self._workers)
                idx = min(
                    ((self._cursor + offset) % n for offset in range(n)),
                    key=lambda i: self._workers[i].load,
                )
                self._cursor = (idx + 1) % n
                worker = self._workers[idx]
                worker.load += 1
                try:
                    worker.loop.call_soon_threadsafe(worker.schedule, scope, responder)
                    return
                except RuntimeError:
                    worker.load -= 1
        self._reject(responder)

    def _is_closing(self):
        with self._lock:
            return self._closing

    def _begin_shutdown(self, *, graceful=False):
        needs_task = self._shutdown_task is None or (
            self._shutdown_task.done() and any(w.thread.is_alive() for w in self._workers)
        )
        with self._lock:
            if not graceful:
                self._closing = True
            elif needs_task:
                if not self._closing and self._server is not None and self.graceful_shutdown_timeout:
                    self._server.seal_admission()
                    self._grace_deadline = self._loop.time() + self.graceful_shutdown_timeout
                else:
                    self._closing = True
        if needs_task:
            self._shutdown_task = self._loop.create_task(self._shutdown())
            self._shutdown_task.add_done_callback(Lifespan._observe)

    async def _shutdown(self):
        error = None
        try:
            if self._server is not None:
                if self._grace_deadline is not None:
                    await wait_for_grace(self._server, self._grace_deadline, self._is_closing)
                with self._lock:
                    self._closing = True
                await asyncio.to_thread(self._server.shutdown)
        except Exception as exc:
            error = exc
        finally:
            self._server = None
        results = await asyncio.gather(
            *(worker.stop() for worker in self._workers), return_exceptions=True
        )
        if error is not None:
            raise error
        for result in results:
            if isinstance(result, BaseException):
                raise result

    async def shutdown(self):
        if self._loop is None:
            return
        if asyncio.get_running_loop() is not self._loop:
            raise RuntimeError("shutdown must use the startup loop")
        if self._starting:
            raise RuntimeError("startup in progress; cancel start first")
        self._begin_shutdown(graceful=True)
        await asyncio.shield(self._shutdown_task)

    async def __aenter__(self):
        return await self.start()

    async def __aexit__(self, exc_type, exc, tb):
        await self.shutdown()
