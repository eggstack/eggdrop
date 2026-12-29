import asyncio
from flask import Flask, request
from eggdrop import WSGIServer


def create_app():
    app = Flask(__name__)

    @app.get("/")
    def hello():
        return "Hello from EggDrop"

    @app.post("/echo")
    def echo():
        return request.get_data(), 200, {"Content-Type": "application/octet-stream"}

    return app


def create_server(port=8000):
    return WSGIServer(create_app(), port=port, workers=8)


async def main():
    async with create_server() as server:
        print(f"Listening on {server.address}", flush=True)
        await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main())
