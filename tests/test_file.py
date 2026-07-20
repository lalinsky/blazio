"""Native async file I/O: blazio.open() aiofiles-compatible object (text +
binary, seekable + streaming) over the loop's _file_* completions."""

import asyncio
import io
import os
import sys
import tempfile

import pytest

import blazio


def _run(coro_factory):
    loop = blazio.new_event_loop()
    try:
        return loop.run_until_complete(coro_factory())
    finally:
        loop.close()


@pytest.fixture
def tmpfile():
    d = tempfile.mkdtemp()
    yield os.path.join(d, "f")


def test_text_write_read(tmpfile):
    async def run():
        async with blazio.open(tmpfile, "w") as f:
            await f.write("line one\n")
            await f.writelines(["line two\n", "line three\n"])
        async with blazio.open(tmpfile, "r") as f:
            assert await f.read(4) == "line"
            await f.seek(0)
            assert await f.readline() == "line one\n"
            assert await f.readlines() == ["line two\n", "line three\n"]

    _run(run)
    assert open(tmpfile).read() == "line one\nline two\nline three\n"


def test_async_iteration(tmpfile):
    async def run():
        async with blazio.open(tmpfile, "w") as f:
            await f.write("a\nb\nc\n")
        got = []
        async with blazio.open(tmpfile) as f:
            async for line in f:
                got.append(line)
        return got

    assert _run(run) == ["a\n", "b\n", "c\n"]


def test_binary_and_concurrent_pread(tmpfile):
    async def run():
        async with blazio.open(tmpfile, "wb") as f:
            assert await f.write(b"0123456789") == 10
        async with blazio.open(tmpfile, "rb") as f:
            assert await f.read() == b"0123456789"
            # three positional reads on one fd, all in flight at once
            chunks = await asyncio.gather(f.pread(2, 0), f.pread(3, 4), f.pread(2, 8))
            assert chunks == [b"01", b"456", b"89"]

    _run(run)


def test_append_not_supported(tmpfile):
    async def run():
        with pytest.raises(NotImplementedError):
            await blazio.open(tmpfile, "a")

    _run(run)


def test_r_plus_mixed_read_write(tmpfile):
    # A write after a read (no intervening seek) must land at the logical
    # position, not past the read-ahead buffer.
    async def run():
        async with blazio.open(tmpfile, "wb") as f:
            await f.write(b"AAAABBBB")
        async with blazio.open(tmpfile, "r+b") as f:
            assert await f.read(4) == b"AAAA"
            await f.write(b"XXXX")            # must overwrite at offset 4
        async with blazio.open(tmpfile, "rb") as f:
            return await f.read()

    assert _run(run) == b"AAAAXXXX"


def test_utf8_roundtrip(tmpfile):
    text = "héllo · wörld ☃\nsecond\n"

    async def run():
        async with blazio.open(tmpfile, "w", encoding="utf-8") as f:
            await f.write(text)
        async with blazio.open(tmpfile, encoding="utf-8") as f:
            return await f.read()

    assert _run(run) == text


def test_truncate_and_seek_end(tmpfile):
    async def run():
        async with blazio.open(tmpfile, "wb") as f:
            await f.write(b"abcdefgh")
        async with blazio.open(tmpfile, "r+b") as f:
            await f.truncate(3)
            await f.seek(0, os.SEEK_END)
            assert await f.tell() == 3

    _run(run)
    assert os.path.getsize(tmpfile) == 3


def test_exclusive_create(tmpfile):
    async def run():
        async with blazio.open(tmpfile, "x") as f:
            await f.write("first")
        with pytest.raises(FileExistsError):
            await blazio.open(tmpfile, "x")

    _run(run)


def test_missing_raises_filenotfound(tmpfile):
    async def run():
        with pytest.raises(FileNotFoundError):
            await blazio.open(tmpfile + ".nope", "r")

    _run(run)


@pytest.mark.skipif(sys.platform == "win32", reason="opening a pipe fd differs on Windows")
def test_seek_not_allowed_on_pipe():
    async def run():
        r, w = os.pipe()
        os.write(w, b"hello\nworld\n")
        os.close(w)
        # wrap the read end as a streaming (non-seekable) file
        async with blazio.open(r, "rb") as f:
            assert f.seekable() is False
            with pytest.raises(Exception):
                await f.seek(0)
            assert await f.readline() == b"hello\n"
            assert await f.read() == b"world\n"

    _run(run)


def test_text_readline_honors_size(tmpfile):
    async def run():
        async with blazio.open(tmpfile, "w") as f:
            await f.write("abcdefghij\nsecond\n")
        async with blazio.open(tmpfile, "r") as f:
            assert await f.readline(4) == "abcd"   # cut before the newline
            assert await f.readline() == "efghij\n"  # rest of the line

    _run(run)


def test_tell_raises_on_pipe():
    async def run():
        r, w = os.pipe()
        os.write(w, b"x")
        os.close(w)
        async with blazio.open(r, "rb") as f:
            with pytest.raises(io.UnsupportedOperation):
                await f.tell()

    _run(run)


def test_write_read_large(tmpfile):
    payload = bytes(range(256)) * 4096  # 1 MiB, forces multiple raw chunks

    async def run():
        async with blazio.open(tmpfile, "wb") as f:
            await f.write(payload)
        async with blazio.open(tmpfile, "rb") as f:
            return await f.read()

    assert _run(run) == payload
