"""Closing the loop with live native transports drains them: each is aborted and
its in-flight ops reaped so connection_lost runs (releasing pins, closing fds,
dropping refs) instead of leaking.
"""

import asyncio

import zioloop


def _open_connections(n):
    lost = []

    class P(asyncio.Protocol):
        def connection_lost(self, exc):
            lost.append(exc)

    async def setup(loop):
        server = await loop.create_server(P, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        for _ in range(n):
            await loop.create_connection(P, "127.0.0.1", port)
        await asyncio.sleep(0.1)  # let the server accept them
        return server

    loop = zioloop.new_event_loop()
    loop.run_until_complete(setup(loop))
    assert not lost  # nothing closed yet
    loop.close()     # drain runs here
    return lost


def test_close_drains_single_connection():
    lost = _open_connections(1)
    # client transport + server-accepted transport
    assert len(lost) == 2


def test_close_drains_many_connections():
    lost = _open_connections(50)
    assert len(lost) == 100  # 50 client + 50 server-side
