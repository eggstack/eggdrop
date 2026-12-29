"""ASGI lifespan 2.0 state machine owned by the serving asyncio loop."""
import asyncio
import math


def validate_timeout(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("lifespan_timeout must be a positive finite number")
    try:
        value = float(value)
    except OverflowError as exc:
        raise ValueError("lifespan_timeout must be a positive finite number") from exc
    if not math.isfinite(value) or value <= 0:
        raise ValueError("lifespan_timeout must be a positive finite number")
    return value


class Lifespan:
    def __init__(self, app, mode, timeout):
        self.app = app
        self.mode = mode
        self.timeout = timeout
        self.state = {}
        self.phase = "new"
        self.task = None
        self._loop = asyncio.get_running_loop()
        self._events = asyncio.Queue(maxsize=1)
        self._startup = self._loop.create_future()
        self._shutdown = self._loop.create_future()
        self._startup_received = False
        self._shutdown_received = False
        self._failure_message = ""

    async def _receive(self):
        event = await self._events.get()
        if event["type"] == "lifespan.startup":
            self._startup_received = True
        else:
            self._shutdown_received = True
        return event

    async def _send(self, event):
        kind = event.get("type")
        if kind in ("lifespan.startup.failed", "lifespan.shutdown.failed"):
            # Bound and sanitize local-only failure text.
            message = event.get("message", "")
            if isinstance(message, str):
                self._failure_message = "".join(
                    c if c.isprintable() else " " for c in message[:1024]
                )
        if self.phase == "startup" and self._startup_received and kind in (
            "lifespan.startup.complete", "lifespan.startup.failed"
        ):
            self.phase = "running" if kind.endswith(".complete") else "failed"
            self._startup.set_result(kind)
        elif self.phase == "shutdown" and self._shutdown_received and kind in (
            "lifespan.shutdown.complete", "lifespan.shutdown.failed"
        ):
            self.phase = "complete" if kind.endswith(".complete") else "failed"
            self._shutdown.set_result(kind)
        else:
            raise RuntimeError("out-of-order ASGI lifespan event")

    def _failure(self, stage):
        detail = ": " + self._failure_message if self._failure_message else ""
        return RuntimeError(f"ASGI lifespan {stage} failed{detail}")

    async def _run(self):
        await self.app({
            "type": "lifespan",
            "asgi": {"version": "3.0", "spec_version": "2.0"},
            "state": self.state,
        }, self._receive, self._send)

    @staticmethod
    def _observe(task):
        # Retrieve late exceptions after bounded cancellation.
        if not task.cancelled():
            task.exception()

    async def abort(self):
        task = self.task
        if task is not None and not task.done():
            task.cancel()
            await asyncio.wait({task}, timeout=min(self.timeout, 1.0))
        if task is not None and task.done():
            self._observe(task)

    async def start(self):
        self.phase = "startup"
        self._events.put_nowait({"type": "lifespan.startup"})
        self.task = self._loop.create_task(self._run())
        self.task.add_done_callback(self._observe)
        try:
            done, _ = await asyncio.wait(
                {self.task, self._startup},
                timeout=self.timeout,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if self._startup in done:
                if self._startup.result() == "lifespan.startup.failed":
                    raise self._failure("startup")
                # Successful startup must remain alive for shutdown.
                if self.task.done():
                    raise RuntimeError("ASGI lifespan exited after startup")
                return True
            if self.task in done:
                if self.mode == "auto" and self.phase == "startup":
                    # Unsupported lifespan cannot retain partially initialized state.
                    self.state.clear()
                    self.phase = "unsupported"
                    return False
                raise RuntimeError("ASGI lifespan did not complete startup")
            raise TimeoutError("ASGI lifespan startup timed out")
        except BaseException:
            self.phase = "failed"
            await self.abort()
            raise

    async def stop(self):
        # Stop only after HTTP ownership has ended.
        if self.phase != "running" or self.task.done():
            self.phase = "failed"
            await self.abort()
            raise RuntimeError("ASGI lifespan exited before shutdown")
        self.phase = "shutdown"
        self._events.put_nowait({"type": "lifespan.shutdown"})
        deadline = self._loop.time() + self.timeout
        try:
            done, _ = await asyncio.wait(
                {self.task, self._shutdown},
                timeout=self.timeout,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if self._shutdown not in done:
                if self.task in done:
                    raise RuntimeError("ASGI lifespan did not complete shutdown")
                raise TimeoutError("ASGI lifespan shutdown timed out")
            if self._shutdown.result() == "lifespan.shutdown.failed":
                raise self._failure("shutdown")
            # Join the coroutine within the same shutdown deadline.
            if not self.task.done():
                done, _ = await asyncio.wait(
                    {self.task}, timeout=max(0, deadline - self._loop.time())
                )
                if self.task not in done:
                    raise TimeoutError("ASGI lifespan task did not exit after shutdown")
            if self.task.cancelled() or self.task.exception() is not None:
                raise RuntimeError("ASGI lifespan task failed after shutdown")
        except BaseException:
            self.phase = "failed"
            await self.abort()
            raise
