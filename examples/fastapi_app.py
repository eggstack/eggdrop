import asyncio
from fastapi import FastAPI
from eggdrop import Server


def create_app():
    app = FastAPI()

    @app.get("/")
    async def hello():
        return {"hello": "world"}

    @app.post("/echo")
    async def echo(value: dict):
        return value

    return app


def create_server(port=8000):
    return Server(create_app(), port=port, lifespan="on")


async def main():
    async with create_server() as server:
        print(f"Listening on {server.address}", flush=True)
        await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main())
