from ._native import PreboundListener

_UNSET = object()


def resolve_listener(host, port, listener):
    if listener is None:
        return ("127.0.0.1" if host is _UNSET else host,
                8000 if port is _UNSET else port)
    if not isinstance(listener, PreboundListener):
        raise TypeError("listener must be a PreboundListener")
    if host is not _UNSET or port is not _UNSET:
        raise ValueError("listener is mutually exclusive with host and port")
    return listener.address
