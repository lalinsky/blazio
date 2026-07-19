"""Minimal keep-alive HTTP/1.1 server for benchmarking, on a chosen loop.

    python bench/http_server.py <asyncio|uvloop|rsloop|zioloop> [body_bytes]

It does the least possible to be a real HTTP server an external tool (wrk, ab,
hey) can hammer: per connection, read until the blank line that ends the request
headers (\\r\\n\\r\\n), then write a fixed static response and keep the
connection open for the next request (HTTP/1.1 keep-alive). Request method, path,
and body are ignored. Binds 127.0.0.1:0 and prints the port on stdout.

    wrk -t4 -c100 -d10s http://127.0.0.1:<port>/
"""

import asyncio
import socket
import sys

RECV_MAX = 65536
HEADER_END = b"\r\n\r\n"


def make_response(body_bytes):
    body = b"x" * body_bytes
    head = (
        b"HTTP/1.1 200 OK\r\n"
        b"Content-Type: text/plain\r\n"
        b"Content-Length: " + str(body_bytes).encode() + b"\r\n"
        b"Connection: keep-alive\r\n"
        b"\r\n"
    )
    return head + body


async def handle(loop, conn, response):
    conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    buf = bytearray()
    try:
        with conn:
            while True:
                # Serve every complete request already buffered (pipelining),
                # then read more. recv returning b"" means the peer closed.
                idx = buf.find(HEADER_END)
                if idx == -1:
                    data = await loop.sock_recv(conn, RECV_MAX)
                    if not data:
                        return
                    buf += data
                    continue
                del buf[: idx + len(HEADER_END)]  # consume one request
                await loop.sock_sendall(conn, response)
    except (OSError, asyncio.CancelledError):
        pass


async def serve(loop, srv, response):
    while True:
        conn, _ = await loop.sock_accept(srv)
        loop.create_task(handle(loop, conn, response))


def make_loop(name):
    if name == "asyncio":
        return asyncio.new_event_loop()
    if name == "uvloop":
        import uvloop
        return uvloop.new_event_loop()
    if name == "rsloop":
        import rsloop
        return rsloop.new_event_loop()
    if name == "zioloop":
        import zioloop
        return zioloop.EventLoop()
    raise SystemExit(f"unknown loop: {name}")


def main():
    name = sys.argv[1]
    body_bytes = int(sys.argv[2]) if len(sys.argv) > 2 else 1024
    response = make_response(body_bytes)

    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", 0))
    srv.listen(1024)
    srv.setblocking(False)
    print(srv.getsockname()[1], flush=True)

    loop = make_loop(name)
    asyncio.set_event_loop(loop)
    try:
        loop.run_until_complete(serve(loop, srv, response))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
