"""End-to-end socket test: an echo server AND client, both on zioloop,
exercising sock_accept / sock_recv / sock_sendall / sock_connect over ev Net
completions."""

import asyncio
import socket

import zioloop


async def handle(loop, conn):
    with conn:
        while True:
            data = await loop.sock_recv(conn, 4096)
            if not data:
                break
            await loop.sock_sendall(conn, data)


async def echo_server(loop, srv):
    while True:
        conn, _addr = await loop.sock_accept(srv)
        loop.create_task(handle(loop, conn))


async def main():
    loop = asyncio.get_running_loop()

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as srv:
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("127.0.0.1", 0))
        srv.listen(128)
        srv.setblocking(False)
        port = srv.getsockname()[1]

        server_task = loop.create_task(echo_server(loop, srv))

        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as cli:
            cli.setblocking(False)
            await loop.sock_connect(cli, ("127.0.0.1", port))

            messages = [b"hello", b"world", b"x" * 10000, b"zio.ev"]
            for msg in messages:
                await loop.sock_sendall(cli, msg)
                got = b""
                while len(got) < len(msg):
                    chunk = await loop.sock_recv(cli, len(msg) - len(got))
                    assert chunk, "unexpected EOF"
                    got += chunk
                assert got == msg, (len(got), len(msg))

        server_task.cancel()
    return "ok"


def test_echo():
    asyncio.set_event_loop_policy(zioloop.EventLoopPolicy())
    try:
        assert asyncio.run(main()) == "ok"
    finally:
        asyncio.set_event_loop_policy(None)


if __name__ == "__main__":
    test_echo()
    print("echo server+client over zio.ev: ok")
    print("ALL PASSED")
