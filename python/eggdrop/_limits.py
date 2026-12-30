"""Validated, immutable per-listener resource limits."""
from dataclasses import dataclass
import math


@dataclass(frozen=True, slots=True)
class Limits:
    """Bounds shared by ASGI, RSGI and WSGI listeners."""

    max_connections: int = 64
    max_request_body_bytes: int = 1024 * 1024
    max_request_header_fields: int = 100
    max_request_header_bytes: int = 32 * 1024
    max_buffered_response_bytes: int = 1024 * 1024
    max_response_header_fields: int = 100
    max_response_header_bytes: int = 32 * 1024
    max_websocket_message_bytes: int = 1024 * 1024
    header_read_timeout: float = 10.0
    body_read_timeout: float = 30.0
    handler_timeout: float = 10.0
    response_write_timeout: float = 10.0

    def __post_init__(self):
        for name, low, high in (
            ("max_connections", 1, 256),
            ("max_request_body_bytes", 1, 1024 * 1024),
            ("max_request_header_fields", 1, 100),
            ("max_request_header_bytes", 1024, 32 * 1024),
            ("max_buffered_response_bytes", 1, 1024 * 1024),
            ("max_response_header_fields", 1, 100),
            ("max_response_header_bytes", 1, 32 * 1024),
            ("max_websocket_message_bytes", 128, 1024 * 1024),
        ):
            value = getattr(self, name)
            if type(value) is not int or not low <= value <= high:
                raise ValueError(f"{name} must be an integer in {low}..{high}")
        for name in ("header_read_timeout", "body_read_timeout",
                     "handler_timeout", "response_write_timeout"):
            value = getattr(self, name)
            if (type(value) not in (int, float) or not 0.05 <= value <= 60
                    or not math.isfinite(value)):
                raise ValueError(f"{name} must be a finite number in 0.05..60 seconds")


def validate_limits(limits):
    if limits is None:
        return Limits()
    if type(limits) is not Limits:
        raise TypeError("limits must be an eggdrop.Limits instance")
    limits.__post_init__()
    return limits
