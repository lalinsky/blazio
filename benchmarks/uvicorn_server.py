"""uvicorn (ASGI) server for the benchmark, run as a subprocess on a chosen loop.

    PYTHONPATH=python python benchmarks/uvicorn_server.py <asyncio|uvloop|blazio> [body_bytes]

uvicorn is a much leaner framework than aiohttp: the HTTP parse is C (httptools)
and the per-request Python is minimal, so the workload is far more loop-bound
than aiohttp. That makes it a better showcase for the loop itself.

uvicorn picks the loop via its `loop` config. Built-ins are "asyncio"/"uvloop";
for a custom loop uvicorn imports the string as a loop factory (a zero-arg
callable returning a loop), so we pass "blazio:new_event_loop".

Binds 127.0.0.1:0, prints the port, serves until killed.
"""

import socket
import sys

import uvicorn

LOOP_OPT = {
    "asyncio": "asyncio",
    "uvloop": "uvloop",
    "rsloop": "rsloop:new_event_loop",
    "blazio": "blazio:new_event_loop",
}


def main():
    name = sys.argv[1]
    body = int(sys.argv[2]) if len(sys.argv) > 2 else 1024
    resp_body = b"x" * body
    content_length = str(body).encode()

    if name not in LOOP_OPT:
        raise SystemExit(f"unknown loop: {name}")

    async def app(scope, receive, send):
        t = scope["type"]
        if t == "lifespan":
            while True:
                message = await receive()
                if message["type"] == "lifespan.startup":
                    await send({"type": "lifespan.startup.complete"})
                elif message["type"] == "lifespan.shutdown":
                    await send({"type": "lifespan.shutdown.complete"})
                    return
            return
        # t == "http"
        await send({
            "type": "http.response.start",
            "status": 200,
            "headers": [
                (b"content-type", b"text/plain"),
                (b"content-length", content_length),
            ],
        })
        await send({"type": "http.response.body", "body": resp_body})

    # Create the listen socket with proto=IPPROTO_TCP (not the default 0) so the
    # accepted connections report proto=IPPROTO_TCP. Stock asyncio only sets
    # TCP_NODELAY when sock.proto == IPPROTO_TCP, so with the default proto=0 it
    # silently leaves Nagle on and stalls ~40ms on uvicorn's two-write response.
    # uvloop/blazio set nodelay regardless; this keeps the comparison about the
    # loop, not that asyncio quirk.
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    print(port, flush=True)

    config = uvicorn.Config(
        app,
        loop=LOOP_OPT[name],
        http="httptools",
        log_level="warning",
        access_log=False,
    )
    server = uvicorn.Server(config)
    try:
        server.run(sockets=[sock])
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
