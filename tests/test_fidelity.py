"""asyncio-fidelity fixes surfaced by the uvloop comparison: error delivery to
connection_lost, write-after-eof, is_reading, stop-before-run, dual-stack
create_server, DNS numeric fast-path, writelines scatter."""

import asyncio
import socket
import struct

import pytest

import zioloop


def _run(factory):
    loop = zioloop.new_event_loop()
    try:
        return loop.run_until_complete(factory(loop))
    finally:
        loop.close()


def test_write_after_eof_raises():
    async def run(loop):
        srv = await loop.create_server(asyncio.Protocol, "127.0.0.1", 0)
        port = srv.sockets[0].getsockname()[1]
        _, w = await asyncio.open_connection("127.0.0.1", port)
        w.transport.write_eof()
        with pytest.raises(RuntimeError):
            w.transport.write(b"x")
        w.transport.abort()
        srv.close()
        await srv.wait_closed()

    _run(run)


def test_is_reading():
    async def run(loop):
        srv = await loop.create_server(asyncio.Protocol, "127.0.0.1", 0)
        port = srv.sockets[0].getsockname()[1]
        _, w = await asyncio.open_connection("127.0.0.1", port)
        t = w.transport
        assert t.is_reading() is True
        t.pause_reading()
        assert t.is_reading() is False
        t.resume_reading()
        assert t.is_reading() is True
        t.abort()
        srv.close()
        await srv.wait_closed()

    _run(run)


def test_connection_lost_gets_exception_on_reset():
    lost = []

    class P(asyncio.Protocol):
        def connection_lost(self, exc):
            lost.append(exc)

    async def run(loop):
        srv = await loop.create_server(P, "127.0.0.1", 0)
        port = srv.sockets[0].getsockname()[1]
        cs = socket.socket()
        cs.connect(("127.0.0.1", port))
        # SO_LINGER 0 -> RST on close
        cs.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        await asyncio.sleep(0.05)
        cs.close()
        await asyncio.sleep(0.1)
        srv.close()
        await srv.wait_closed()

    _run(run)
    # the error is delivered as a real exception (subclass), not None
    assert lost and isinstance(lost[0], ConnectionError)


def test_writelines_scatter():
    got = bytearray()

    class Collect(asyncio.Protocol):
        def data_received(self, data):
            got.extend(data)

    async def run(loop):
        srv = await loop.create_server(Collect, "127.0.0.1", 0)
        port = srv.sockets[0].getsockname()[1]
        _, w = await asyncio.open_connection("127.0.0.1", port)
        w.transport.writelines([b"aaa", b"bbb", b"ccc"])
        await w.drain()
        await asyncio.sleep(0.05)
        w.close()
        srv.close()
        await srv.wait_closed()

    _run(run)
    assert bytes(got) == b"aaabbbccc"


def test_stop_before_run_returns():
    loop = zioloop.new_event_loop()
    loop.stop()
    loop.run_forever()  # must return, not hang
    loop.close()


def test_dualstack_create_server_host_none():
    async def run(loop):
        srv = await loop.create_server(asyncio.Protocol, None, 0)
        srv.close()
        await srv.wait_closed()

    _run(run)  # would EADDRINUSE without IPV6_V6ONLY


def test_dns_numeric_fast_path_skips_executor():
    loop = zioloop.new_event_loop()
    calls = []
    orig = loop.run_in_executor
    loop.run_in_executor = lambda *a, **k: (calls.append(1), orig(*a, **k))[1]

    async def run():
        res = await loop.getaddrinfo("127.0.0.1", 80, type=socket.SOCK_STREAM)
        assert res[0][4][0] == "127.0.0.1"

    try:
        loop.run_until_complete(run())
    finally:
        loop.close()
    assert calls == []  # literal resolved without a thread hop


def test_cross_loop_guard():
    outer = zioloop.new_event_loop()

    async def run():
        inner = zioloop.new_event_loop()
        try:
            with pytest.raises(RuntimeError):
                inner.run_forever()  # another loop already running
        finally:
            inner.close()

    try:
        outer.run_until_complete(run())
    finally:
        outer.close()
