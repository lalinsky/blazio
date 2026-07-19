"""Subprocess support: stdlib Unix pipe transports on our add_reader/add_writer,
child reaping via the native ProcessWait (io_uring waitid) instead of SIGCHLD.
"""

import asyncio
import sys

import pytest

import zioloop
from asyncio.subprocess import PIPE

pytestmark = pytest.mark.skipif(
    sys.platform == "win32", reason="subprocess support is Unix-only here"
)


def _run(coro_factory):
    loop = zioloop.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        return loop.run_until_complete(coro_factory())
    finally:
        loop.close()
        asyncio.set_event_loop(None)


def test_exec_capture_stdout():
    async def main():
        proc = await asyncio.create_subprocess_exec("echo", "hello world", stdout=PIPE)
        out, _ = await proc.communicate()
        return out, proc.returncode

    out, rc = _run(main)
    assert out == b"hello world\n"
    assert rc == 0


def test_stdin_stdout_roundtrip():
    async def main():
        proc = await asyncio.create_subprocess_exec("cat", stdin=PIPE, stdout=PIPE)
        out, _ = await proc.communicate(b"round trip\n")
        return out

    assert _run(main) == b"round trip\n"


def test_exit_code():
    async def main():
        proc = await asyncio.create_subprocess_exec("false")
        return await proc.wait()

    assert _run(main) == 1


def test_shell():
    async def main():
        proc = await asyncio.create_subprocess_shell("echo $((2 + 3))", stdout=PIPE)
        out, _ = await proc.communicate()
        return out.strip()

    assert _run(main) == b"5"


def test_kill_returns_negative_signal():
    async def main():
        proc = await asyncio.create_subprocess_exec("sleep", "10")
        proc.kill()
        return await proc.wait()

    assert _run(main) == -9  # -SIGKILL


def test_large_stdout():
    async def main():
        proc = await asyncio.create_subprocess_exec("seq", "100000", stdout=PIPE)
        out, _ = await proc.communicate()
        return out.count(b"\n")

    assert _run(main) == 100000
