import asyncio

import django
from django.conf import settings
from django.core.wsgi import get_wsgi_application
from django.http import HttpResponse, StreamingHttpResponse
from django.urls import path

from eggdrop import WSGIServer


def hello(request):
    return HttpResponse("Hello from EggDrop")


def echo(request):
    if request.method != "POST":
        return HttpResponse(status=405)
    return HttpResponse(request.body, content_type="application/octet-stream")


def stream(request):
    return StreamingHttpResponse(iter((b"hello ", b"from EggDrop\n")), content_type="text/plain")


urlpatterns = [path("", hello), path("echo", echo), path("stream", stream)]


def create_app():
    if not settings.configured:
        settings.configure(
            DEBUG=False,
            SECRET_KEY="local-example-only",
            ROOT_URLCONF=__name__,
            ALLOWED_HOSTS=["localhost", "127.0.0.1"],
            INSTALLED_APPS=[],
            MIDDLEWARE=[],
            USE_TZ=True,
        )
    django.setup()
    return get_wsgi_application()


def create_server(port=8000):
    return WSGIServer(create_app(), port=port, workers=8)


async def main():
    async with create_server() as server:
        print(f"Listening on {server.address}", flush=True)
        await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main())
