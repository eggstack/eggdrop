import asyncio
import contextlib
from urllib.parse import unquote_to_bytes

async def run_websocket(owner, raw_scope, responder, disconnected):
    if responder.closed:
        responder.release_app()
        return
    loop = owner._loop
    scope = dict(raw_scope)
    raw_path = scope.pop("raw_path")
    scope.update(type="websocket", asgi={"version": "3.0", "spec_version": "2.5"},
                 path=unquote_to_bytes(raw_path).decode("utf-8", "replace"),
                 root_path="", extensions={"websocket.http.response": {}})
    if raw_path.startswith(b"/"):
        scope["raw_path"] = raw_path
    if owner._lifespan is not None:
        scope["state"] = owner._lifespan.state.copy()

    receive_lock = asyncio.Lock()
    send_lock = asyncio.Lock()
    first = True
    accepted = False
    ended = False
    pending = None
    denial = None
    denial_stream = None

    def disconnect_event():
        code, reason = responder.close_info()
        return {"type": "websocket.disconnect", "code": code, "reason": reason}

    def new_result():
        future = loop.create_future()

        def settle(*args):
            if not future.done():
                future.set_result(args)

        def notify(*args):
            loop.call_soon_threadsafe(settle, *args)

        return future, notify

    async def wait_result(future):
        stop = asyncio.create_task(disconnected.wait())
        try:
            await asyncio.wait({future, stop}, return_when=asyncio.FIRST_COMPLETED)
            return future.result() if future.done() else None
        finally:
            stop.cancel()
            await asyncio.gather(stop, return_exceptions=True)

    async def receive():
        nonlocal first, pending
        async with receive_lock:
            if first:
                first = False
                return {"type": "websocket.connect"}
            if ended or disconnected.is_set() or responder.closed:
                return disconnect_event()
            if not accepted:
                raise RuntimeError("accept or close the WebSocket before receiving again")
            if pending is None:
                future, notify = new_result()
                if not responder.request_read(notify):
                    return disconnect_event()
                pending = future
            result = await wait_result(pending)
            pending = None
            if result is None:
                return disconnect_event()
            kind, data = result
            if kind == "text":
                return {"type": "websocket.receive", "text": data.decode("utf-8")}
            if kind == "bytes":
                return {"type": "websocket.receive", "bytes": data}
            return disconnect_event()

    async def write(kind, data=b"", code=1000, reason=""):
        future, notify = new_result()
        try:
            responder.send_message(kind, data, code, reason, notify)
        except RuntimeError as error:
            raise OSError("WebSocket closed") from error
        result = await wait_result(future)
        if result is None and kind == "close":
            # The native actor may close before the queued acknowledgement arrives.
            with contextlib.suppress(asyncio.TimeoutError):
                result = await asyncio.wait_for(asyncio.shield(future), 0.25)
        if result is None or result[0] != "ok":
            raise OSError("WebSocket closed")

    async def send(event):
        nonlocal accepted, ended, denial, denial_stream
        async with send_lock:
            if ended or responder.closed:
                raise OSError("WebSocket closed")
            kind = event["type"]
            if kind == "websocket.http.response.start" and not accepted and denial is None:
                if first:
                    raise RuntimeError("receive websocket.connect first")
                status = event["status"]
                if type(status) is not int or not 200 <= status <= 599 or event.get("trailers", False):
                    raise ValueError("unsupported WebSocket denial status or trailers")
                headers = []
                total = 0
                for name, value in event.get("headers", []):
                    if not isinstance(name, bytes) or not isinstance(value, bytes):
                        raise TypeError("headers must be byte pairs")
                    total += len(name) + len(value)
                    if len(headers) >= owner.limits.max_response_header_fields or total > owner.limits.max_response_header_bytes:
                        raise ValueError("response headers exceed limit")
                    headers.append((name, value))
                denial = status, headers
            elif kind == "websocket.http.response.body" and denial is not None:
                body = event.get("body", b"")
                if not isinstance(body, bytes):
                    raise TypeError("body must be bytes")
                more = bool(event.get("more_body", False))
                if denial_stream is None:
                    status, headers = denial
                    denial_stream = responder.denial_response(status, headers, body, more)
                if denial_stream is not None:
                    for offset in range(0, len(body), 64 * 1024):
                        chunk = body[offset:offset + 64 * 1024]
                        while True:
                            future, notify = new_result()
                            if denial_stream.closed:
                                raise OSError("WebSocket denial closed")
                            if denial_stream.try_chunk(chunk, notify):
                                break
                            if await wait_result(future) is None:
                                raise OSError("WebSocket denial closed")
                    if not more:
                        denial_stream.finish_stream()
                if not more:
                    ended = True
            elif denial is not None:
                raise RuntimeError("WebSocket denial already selected")
            elif kind == "websocket.accept" and not accepted:
                if first:
                    raise RuntimeError("receive websocket.connect first")
                subprotocol = event.get("subprotocol")
                if subprotocol is not None and not isinstance(subprotocol, str):
                    raise TypeError("subprotocol must be a string")
                headers = []
                total = 0
                for name, value in event.get("headers", []):
                    if not isinstance(name, bytes) or not isinstance(value, bytes):
                        raise TypeError("headers must be byte pairs")
                    total += len(name) + len(value)
                    if len(headers) >= 30 or total > 8192:
                        raise ValueError("WebSocket response headers exceed limit")
                    headers.append((name, value))
                future, notify = new_result()
                responder.accept(subprotocol, headers, notify)
                if await wait_result(future) is None:
                    raise OSError("WebSocket upgrade failed")
                accepted = True
            elif kind == "websocket.close":
                code, reason = event.get("code", 1000), event.get("reason", "")
                if type(code) is not int or not isinstance(reason, str):
                    raise TypeError("invalid WebSocket close")
                if accepted:
                    await write("close", code=code, reason=reason)
                else:
                    responder.deny()
                ended = True
            elif kind == "websocket.send" and accepted:
                data, text = event.get("bytes"), event.get("text")
                if isinstance(data, bytes) and text is None:
                    message_kind = "bytes"
                elif isinstance(text, str) and data is None:
                    if len(text) > owner.limits.max_websocket_message_bytes:
                        raise ValueError("WebSocket message exceeds limit")
                    data = text.encode("utf-8")
                    message_kind = "text"
                else:
                    raise TypeError("exactly one of bytes or text is required")
                if len(data) > owner.limits.max_websocket_message_bytes:
                    raise ValueError("WebSocket message exceeds limit")
                await write(message_kind, data)
            else:
                raise RuntimeError("unsupported or out-of-order WebSocket event")

    async def invoke():
        await owner.app(scope, receive, send)

    app = asyncio.create_task(invoke())
    stop = asyncio.create_task(disconnected.wait())
    try:
        done, _ = await asyncio.wait({app, stop}, return_when=asyncio.FIRST_COMPLETED)
        if app not in done:
            # Let an application receive the close event, then enforce bounded cleanup.
            await asyncio.wait({app}, timeout=0.25)
            return
        await app
        if not ended and not responder.closed:
            if accepted:
                await write("close", code=1000)
            elif denial is None:
                responder.deny()
            elif denial_stream is None:
                responder.fail_denial()
    except asyncio.CancelledError:
        raise
    except Exception:
        if not responder.closed and not ended:
            with contextlib.suppress(Exception):
                if accepted:
                    await write("close", code=1011)
                elif denial is not None and denial_stream is None:
                    responder.fail_denial()
                elif denial is None:
                    responder.fail()
    finally:
        for task in (app, stop):
            if not task.done():
                task.cancel()
        cleanup = asyncio.gather(app, stop, return_exceptions=True)
        interrupted = False
        while not cleanup.done():
            try:
                await asyncio.shield(cleanup)
            except asyncio.CancelledError:
                interrupted = True
        if pending is not None and not pending.done():
            pending.cancel()
        if denial_stream is not None:
            denial_stream.release_app()
        responder.release_app()
        if interrupted:
            raise asyncio.CancelledError
