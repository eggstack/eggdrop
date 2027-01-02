"""Bounded application drain before native cancellation."""
import asyncio
import math


def listener_serving(native, inactive):
    return native is not None and not inactive and not native.finished and native.admission.accepting


def validate_grace_timeout(value):
    message = "graceful_shutdown_timeout must be a finite number in 0..60 seconds"
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(message)
    try:
        value = float(value)
    except OverflowError:
        raise ValueError(message) from None
    if not math.isfinite(value) or not 0 <= value <= 60:
        raise ValueError(message)
    return value


async def wait_for_grace(native, deadline, closing):
    loop = asyncio.get_running_loop()
    while not closing() and not native.application_drained and not native.finished:
        remaining = deadline - loop.time()
        if remaining <= 0:
            break
        await asyncio.sleep(min(remaining, 0.02))
