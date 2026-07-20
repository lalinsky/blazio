"""add_reader/add_writer readiness API, backed by persistent native NetPoll
watchers (level-triggered: the callback runs on readiness and the poll re-arms).
"""

import asyncio
import os
import socket
import sys

import pytest

import blazio

pytestmark = pytest.mark.skipif(
    sys.platform == "win32", reason="add_reader/add_writer are not supported on Windows"
)


def _run(factory):
    loop = blazio.new_event_loop()
    try:
        return loop.run_until_complete(factory(loop))
    finally:
        loop.close()


def test_add_reader_dispatch_and_remove():
    async def run(loop):
        r, w = os.pipe()
        os.set_blocking(r, False)
        got = bytearray()
        done = asyncio.Event()

        def on_readable():
            chunk = os.read(r, 1024)
            got.extend(chunk)
            if b"end" in chunk:
                assert loop.remove_reader(r) is True
                done.set()

        loop.add_reader(r, on_readable)
        loop.call_later(0.02, lambda: os.write(w, b"hello "))
        loop.call_later(0.04, lambda: os.write(w, b"end"))
        await asyncio.wait_for(done.wait(), timeout=5)
        os.close(r)
        os.close(w)
        return bytes(got)

    assert _run(run) == b"hello end"


def test_add_writer_self_removing_called_once():
    async def run(loop):
        a, b = socket.socketpair()
        a.setblocking(False)
        b.setblocking(False)
        calls = []
        done = asyncio.Event()

        def on_writable():
            a.send(b"xyz")
            calls.append(1)
            loop.remove_writer(a.fileno())
            done.set()

        loop.add_writer(a.fileno(), on_writable)
        await asyncio.wait_for(done.wait(), timeout=5)
        received = b.recv(10)
        a.close()
        b.close()
        return received, len(calls)

    received, n = _run(run)
    assert received == b"xyz"
    assert n == 1  # a level-triggered writer that removes itself fires exactly once


def test_add_reader_replaces_and_binds_args():
    async def run(loop):
        r, w = os.pipe()
        os.set_blocking(r, False)
        seen = []
        done = asyncio.Event()

        loop.add_reader(r, lambda tag: seen.append(("A", tag)), "first")
        # re-adding for the same fd replaces the previous watcher
        loop.add_reader(r, lambda tag: (os.read(r, 100), seen.append(("B", tag)), done.set()), "second")
        os.write(w, b"z")
        await asyncio.wait_for(done.wait(), timeout=5)
        loop.remove_reader(r)
        os.close(r)
        os.close(w)
        return seen

    assert _run(run) == [("B", "second")]


def test_remove_absent_returns_false():
    async def run(loop):
        r, w = os.pipe()
        try:
            return loop.remove_reader(r)
        finally:
            os.close(r)
            os.close(w)

    assert _run(run) is False
