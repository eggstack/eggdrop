"""Small import targets for the foreground command-line server."""


async def asgi(scope, receive, send):
    await send({"type": "http.response.start", "status": 200,
                "headers": [(b"content-type", b"text/plain")]})
    await send({"type": "http.response.body", "body": b"hello from ASGI\n"})


def asgi_factory():
    async def application(scope, receive, send):
        await asgi(scope, receive, send)

    return application


def wsgi(environ, start_response):
    start_response("200 OK", [("Content-Type", "text/plain")])
    return [b"hello from WSGI\n"]


async def rsgi(scope, protocol):
    protocol.response_str(200, [("content-type", "text/plain")], "hello from RSGI\n")
