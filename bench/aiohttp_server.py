"""aiohttp server for the benchmark, run as a subprocess on a chosen loop.

    python bench/aiohttp_server.py <asyncio|uvloop|rsloop|zioloop> [body_bytes]

Unlike http_server.py (raw sockets), this drives the full aiohttp stack on top
of the loop's Transport/Protocol layer — a realistic ecosystem workload. Binds
127.0.0.1:0, prints the port, serves until killed.
"""

import asyncio
import gc
import sys

from aiohttp import web
if "nogc" in sys.argv: gc.disable()


async def serve(body_bytes):
    resp_body = b"x" * body_bytes

    async def handle(request):
        return web.Response(body=resp_body, content_type="text/plain")

    app = web.Application()
    app.add_routes([web.get("/", handle), web.get("/{tail:.*}", handle)])
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    print(port, flush=True)
    await asyncio.Event().wait()  # serve until the process is killed


def main():
    name = sys.argv[1]
    body = int(sys.argv[2]) if len(sys.argv) > 2 else 1024
    if name == "uvloop":
        import uvloop
        asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())
    elif name == "rsloop":
        import rsloop
        asyncio.set_event_loop_policy(rsloop.EventLoopPolicy())
    elif name == "zioloop":
        import zioloop
        asyncio.set_event_loop_policy(zioloop.EventLoopPolicy())
    elif name != "asyncio":
        raise SystemExit(f"unknown loop: {name}")
    try:
        asyncio.run(serve(body))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
