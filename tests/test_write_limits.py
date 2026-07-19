"""Tunable write-buffer flow control: set_write_buffer_limits changes when the
transport calls protocol.pause_writing()/resume_writing()."""

import asyncio
import socket

import pytest

import zioloop


def _run(factory):
    loop = zioloop.new_event_loop()
    try:
        return loop.run_until_complete(factory(loop))
    finally:
        loop.close()


async def _serve_never_read(loop):
    lsock = socket.socket()
    lsock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    lsock.bind(("127.0.0.1", 0))
    lsock.listen()
    lsock.setblocking(False)
    port = lsock.getsockname()[1]

    async def accept_and_hold():
        conn, _ = await loop.sock_accept(lsock)
        await asyncio.sleep(1)
        conn.close()

    task = loop.create_task(accept_and_hold())
    return lsock, port, task


async def _probe_pause(loop, high_limit):
    lsock, port, task = await _serve_never_read(loop)
    paused = []

    class P(asyncio.Protocol):
        def connection_made(self, t):
            self.t = t
            if high_limit is not None:
                t.set_write_buffer_limits(high=high_limit)
            t.write(b"x" * (1024 * 1024))  # 1 MB buffered at once

        def pause_writing(self):
            paused.append(1)

    ct, _ = await loop.create_connection(lambda: P(), "127.0.0.1", port)
    await asyncio.sleep(0.1)
    ct.abort()
    task.cancel()
    lsock.close()
    return len(paused)


def test_default_high_water_pauses():
    assert _run(lambda loop: _probe_pause(loop, None)) >= 1


def test_raised_high_water_suppresses_pause():
    assert _run(lambda loop: _probe_pause(loop, 8 * 1024 * 1024)) == 0


def test_get_and_derive_defaults():
    async def run(loop):
        lsock, port, task = await _serve_never_read(loop)
        result = {}

        class P(asyncio.Protocol):
            def connection_made(self, t):
                t.set_write_buffer_limits(high=1000)          # low derives to high//4
                result["derived"] = t.get_write_buffer_limits()
                t.set_write_buffer_limits(low=100)             # high derives to 4*low
                result["from_low"] = t.get_write_buffer_limits()
                with pytest.raises(ValueError):                # low > high
                    t.set_write_buffer_limits(high=10, low=100)
                t.abort()

        await loop.create_connection(lambda: P(), "127.0.0.1", port)
        await asyncio.sleep(0.05)
        task.cancel()
        lsock.close()
        return result

    r = _run(run)
    assert r["derived"] == (250, 1000)
    assert r["from_low"] == (100, 400)
