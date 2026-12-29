import asyncio
from fastapi import FastAPI
from eggdrop import ThreadedServer


def create_app():
    app = FastAPI()

    @app.get("/")
    async def hello():
        return {"hello": "world"}

    return app


def create_server(port=8000):
    return ThreadedServer(create_app, app_factory=True, workers=2,
                          max_tasks=16, port=port, lifespan="on")


async def main():
    async with create_server() as server:
        print(f"Listening on {server.address}", flush=True)
        await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main())
