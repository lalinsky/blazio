"""aiofiles-compatible async file objects backed by the loop's native
``_file_*`` completions (ev.File* under the hood).

The only awaited work is the raw positional/streaming read/write; buffering,
text decoding, universal newlines and line splitting are in-memory transforms
on top -- so text mode runs on the same completions as binary, no thread pool
in our code. Seekable files (regular files) use positional ops with a tracked
offset; non-seekable ones (pipes, ttys) use the streaming ops and reject seek,
mirroring both zio.File and Python's own io semantics.
"""

from __future__ import annotations

import asyncio
import codecs
import io
import locale
import os
import stat

# _file_open flag bits, mirrored in module.zig.
_CREATE = 1
_READ = 2
_WRITE = 4
_TRUNC = 8
_EXCL = 16

_CHUNK = 64 * 1024  # raw read/write granularity


def _parse_mode(mode):
    """(flags, mode_bits, text, readable, writable, append) from a mode string."""
    orig = mode
    binary = "b" in mode
    text = "t" in mode or not binary
    if binary and "t" in mode:
        raise ValueError("can't have text and binary mode at once")
    m = mode.replace("b", "").replace("t", "")
    plus = "+" in m
    m = m.replace("+", "")
    if m not in ("r", "w", "a", "x"):
        raise ValueError(f"invalid mode: {orig!r}")

    flags = 0
    append = m == "a"
    if m == "r":
        readable, writable = True, plus
        if plus:
            flags |= _WRITE
        flags |= _READ
    elif m == "w":
        readable, writable = plus, True
        flags |= _CREATE | _WRITE | _TRUNC | (_READ if plus else 0)
    elif m == "a":
        # Append is emulated (open at file size + positional writes), which is
        # not atomic against concurrent appenders and stops targeting EOF after
        # a seek, so it diverges from builtins.open("a"). Disabled until done
        # properly; the emulation below (and the `append` open path) stays for
        # when we re-enable it.
        raise NotImplementedError("append mode ('a') is not yet supported")
        readable, writable = plus, True  # noqa: unreachable (kept for re-enable)
        flags |= _CREATE | _WRITE | (_READ if plus else 0)
    elif m == "x":
        readable, writable = plus, True
        flags |= _CREATE | _WRITE | _EXCL | (_READ if plus else 0)
    return flags, 0o666, text, readable, writable, append


class _AsyncFileIO:
    """Buffered binary file. Positional when seekable (tracks ``_pos``), else
    streaming. ``_pos`` is the raw offset of the next raw read; the read-ahead
    buffer sits logically before it, so ``tell() == _pos - len(_rbuf)``."""

    def __init__(self, loop, fd, *, seekable, pos, readable, writable, name,
                 close_fd=True):
        self._loop = loop
        self._fd = fd
        self._seekable = seekable
        self._pos = pos
        self._readable = readable
        self._writable = writable
        self._name = name
        self._close_fd = close_fd
        self._rbuf = b""
        self._wbuf = bytearray()
        self._closed = False

    # -- raw dispatch --------------------------------------------------------

    async def _raw_read(self, size):
        if self._seekable:
            d = await self._loop._file_pread(self._fd, size, self._pos)
            self._pos += len(d)
        else:
            d = await self._loop._file_read(self._fd, size)
        return d

    async def _raw_write(self, data):
        if self._seekable:
            n = await self._loop._file_pwrite(self._fd, data, self._pos)
            self._pos += n
        else:
            n = await self._loop._file_write(self._fd, data)
        return n

    def _check_readable(self):
        if self._closed:
            raise ValueError("I/O operation on closed file")
        if not self._readable:
            raise io.UnsupportedOperation("not readable")

    def _check_writable(self):
        if self._closed:
            raise ValueError("I/O operation on closed file")
        if not self._writable:
            raise io.UnsupportedOperation("not writable")

    # Reconcile the read-ahead and write-behind buffers when switching direction
    # on an r+ file: reads and writes share the raw offset (_pos), which sits
    # len(_rbuf) ahead of the logical position, so a naive write after a read
    # would land past the unconsumed bytes.
    async def _switch_to_read(self):
        if self._wbuf:
            await self.flush()

    def _switch_to_write(self):
        if self._rbuf:
            if self._seekable:
                self._pos -= len(self._rbuf)  # rewind past the read-ahead
            self._rbuf = b""

    # -- read ----------------------------------------------------------------

    async def read(self, size=-1):
        self._check_readable()
        await self._switch_to_read()
        if size is None or size < 0:
            return await self._readall()
        while len(self._rbuf) < size:
            chunk = await self._raw_read(max(size - len(self._rbuf), _CHUNK))
            if not chunk:
                break
            self._rbuf += chunk
        out, self._rbuf = self._rbuf[:size], self._rbuf[size:]
        return out

    async def _readall(self):
        chunks = [self._rbuf] if self._rbuf else []
        self._rbuf = b""
        while True:
            chunk = await self._raw_read(_CHUNK)
            if not chunk:
                break
            chunks.append(chunk)
        return b"".join(chunks)

    async def readline(self, size=-1):
        self._check_readable()
        await self._switch_to_read()
        parts = []
        total = 0
        while True:
            nl = self._rbuf.find(b"\n")
            if nl >= 0:
                end = nl + 1
                if size is not None and 0 <= size < total + end:
                    end = size - total
                line, self._rbuf = self._rbuf[:end], self._rbuf[end:]
                parts.append(line)
                return b"".join(parts)
            if size is not None and 0 <= size <= total + len(self._rbuf):
                cut = size - total
                parts.append(self._rbuf[:cut])
                self._rbuf = self._rbuf[cut:]
                return b"".join(parts)
            parts.append(self._rbuf)
            total += len(self._rbuf)
            self._rbuf = b""
            chunk = await self._raw_read(_CHUNK)
            if not chunk:
                return b"".join(parts)
            self._rbuf = chunk

    async def readlines(self, hint=-1):
        lines = []
        total = 0
        while True:
            line = await self.readline()
            if not line:
                break
            lines.append(line)
            total += len(line)
            if hint is not None and 0 < hint <= total:
                break
        return lines

    def __aiter__(self):
        return self

    async def __anext__(self):
        line = await self.readline()
        if not line:
            raise StopAsyncIteration
        return line

    # -- positional (stateless, safe to issue concurrently) ------------------

    async def pread(self, size, offset):
        if not self._seekable:
            raise io.UnsupportedOperation("pread")
        return await self._loop._file_pread(self._fd, size, offset)

    async def pwrite(self, data, offset):
        if not self._seekable:
            raise io.UnsupportedOperation("pwrite")
        return await self._loop._file_pwrite(self._fd, data, offset)

    # -- write ---------------------------------------------------------------

    async def write(self, data):
        self._check_writable()
        self._switch_to_write()
        self._wbuf += data
        if len(self._wbuf) >= _CHUNK:
            await self.flush()
        return len(data)

    async def writelines(self, lines):
        for line in lines:
            await self.write(line)

    async def flush(self):
        if self._wbuf:
            data = bytes(self._wbuf)
            self._wbuf.clear()
            await self._raw_write(data)

    # -- positioning ---------------------------------------------------------

    async def seek(self, offset, whence=0):
        if not self._seekable:
            raise io.UnsupportedOperation("seek")
        await self.flush()
        cur = self._pos - len(self._rbuf)
        self._rbuf = b""
        if whence == os.SEEK_SET:
            self._pos = offset
        elif whence == os.SEEK_CUR:
            self._pos = cur + offset
        elif whence == os.SEEK_END:
            self._pos = await self._loop._file_size(self._fd) + offset
        else:
            raise ValueError(f"invalid whence: {whence}")
        return self._pos

    async def tell(self):
        if not self._seekable:
            raise io.UnsupportedOperation("tell")
        return self._pos - len(self._rbuf)

    async def truncate(self, size=None):
        self._check_writable()
        if not self._seekable:
            raise io.UnsupportedOperation("truncate")
        await self.flush()
        if size is None:
            size = await self.tell()
        await self._loop._file_truncate(self._fd, size)
        return size

    # -- lifecycle -----------------------------------------------------------

    async def close(self):
        if self._closed:
            return
        try:
            await self.flush()
        finally:
            self._closed = True
            if self._close_fd:
                await self._loop._file_close(self._fd)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        await self.close()

    def fileno(self):
        return self._fd

    def readable(self):
        return self._readable

    def writable(self):
        return self._writable

    def seekable(self):
        return self._seekable

    @property
    def closed(self):
        return self._closed

    @property
    def name(self):
        return self._name


class _AsyncTextFile:
    """Text wrapper: incremental decode/encode + universal newlines over a
    binary ``_AsyncFileIO``. Character counts, not bytes."""

    def __init__(self, binary, encoding, errors, newline):
        self._bin = binary
        self._encoding = encoding
        self._errors = errors or "strict"
        # Read side: universal-newline decoder. translate=True (newline=None)
        # folds \r\n and \r to \n; newline="" recognizes them without folding.
        self._decoder = io.IncrementalNewlineDecoder(
            codecs.getincrementaldecoder(encoding)(self._errors),
            translate=(newline is None),
        )
        self._encoder = codecs.getincrementalencoder(encoding)(self._errors)
        # Write side: newline=None -> \n becomes os.linesep; "\r"/"\r\n" -> that.
        if newline in (None, ""):
            self._write_nl = os.linesep if newline is None else None
        else:
            self._write_nl = newline
        self._newline = newline
        self._cbuf = ""

    async def _fill(self, want):
        while len(self._cbuf) < want:
            chunk = await self._bin.read(_CHUNK)
            self._cbuf += self._decoder.decode(chunk, not chunk)
            if not chunk:
                break

    async def read(self, size=-1):
        if size is None or size < 0:
            data = await self._bin.read()
            self._cbuf += self._decoder.decode(data, True)
            out, self._cbuf = self._cbuf, ""
            return out
        await self._fill(size)
        out, self._cbuf = self._cbuf[:size], self._cbuf[size:]
        return out

    async def readline(self, size=-1):
        parts = []
        total = 0
        while True:
            nl = self._cbuf.find("\n")
            if nl >= 0:
                end = nl + 1
                if size is not None and 0 <= size < total + end:
                    end = size - total
                line, self._cbuf = self._cbuf[:end], self._cbuf[end:]
                parts.append(line)
                return "".join(parts)
            if size is not None and 0 <= size <= total + len(self._cbuf):
                cut = size - total
                parts.append(self._cbuf[:cut])
                self._cbuf = self._cbuf[cut:]
                return "".join(parts)
            parts.append(self._cbuf)
            total += len(self._cbuf)
            self._cbuf = ""
            chunk = await self._bin.read(_CHUNK)
            self._cbuf = self._decoder.decode(chunk, not chunk)
            if not chunk and not self._cbuf:
                return "".join(parts)

    async def readlines(self, hint=-1):
        lines = []
        total = 0
        while True:
            line = await self.readline()
            if not line:
                break
            lines.append(line)
            total += len(line)
            if hint is not None and 0 < hint <= total:
                break
        return lines

    def __aiter__(self):
        return self

    async def __anext__(self):
        line = await self.readline()
        if not line:
            raise StopAsyncIteration
        return line

    async def write(self, s):
        n = len(s)  # characters written, counted before newline translation
        if self._write_nl and "\n" in s:
            s = s.replace("\n", self._write_nl)
        await self._bin.write(self._encoder.encode(s))
        return n

    async def writelines(self, lines):
        for line in lines:
            await self.write(line)

    async def flush(self):
        await self._bin.flush()

    async def seek(self, offset, whence=0):
        # Text position cookies aren't portable; support the common rewind and
        # seek-to-end, resetting the decoder. Other offsets are best-effort.
        if whence == os.SEEK_SET and offset == 0:
            self._decoder.reset()
            self._cbuf = ""
            return await self._bin.seek(0)
        if whence == os.SEEK_END:
            self._decoder.reset()
            self._cbuf = ""
            return await self._bin.seek(offset, whence)
        raise io.UnsupportedOperation("text seek only supports 0 and end")

    async def tell(self):
        return await self._bin.tell()

    async def truncate(self, size=None):
        await self.flush()
        return await self._bin.truncate(size)

    async def close(self):
        await self._bin.close()

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        await self.close()

    def fileno(self):
        return self._bin.fileno()

    def readable(self):
        return self._bin.readable()

    def writable(self):
        return self._bin.writable()

    def seekable(self):
        return self._bin.seekable()

    @property
    def closed(self):
        return self._bin.closed

    @property
    def name(self):
        return self._bin.name

    @property
    def encoding(self):
        return self._encoding


class _OpenContext:
    """Awaitable and async-context-manager, like aiofiles.open()."""

    def __init__(self, file, mode, encoding, errors, newline, closefd):
        self._args = (file, mode, encoding, errors, newline, closefd)
        self._file = None

    async def _open(self):
        file, mode, encoding, errors, newline, closefd = self._args
        flags, mode_bits, text, readable, writable, append = _parse_mode(mode)
        if text and encoding is None:
            encoding = locale.getpreferredencoding(False)
        loop = asyncio.get_running_loop()

        if isinstance(file, int):
            # Wrap an existing descriptor (like builtins.open(fd)); regular files
            # are seekable, pipes/ttys are not.
            fd = file
            seekable = stat.S_ISREG(os.fstat(fd).st_mode)
            close_fd = closefd
        else:
            path = os.fspath(file)
            if isinstance(path, bytes):
                path = os.fsdecode(path)
            fd, pollable = await loop._file_open(path, flags, mode_bits)
            seekable = not pollable
            close_fd = True
        pos = 0
        if append and seekable:
            pos = await loop._file_size(fd)
        binf = _AsyncFileIO(
            loop, fd, seekable=seekable, pos=pos,
            readable=readable, writable=writable, name=file, close_fd=close_fd,
        )
        if text:
            return _AsyncTextFile(binf, encoding, errors, newline)
        return binf

    def __await__(self):
        return self._open().__await__()

    async def __aenter__(self):
        self._file = await self._open()
        return self._file

    async def __aexit__(self, *exc):
        await self._file.close()


def open(file, mode="r", buffering=-1, encoding=None, errors=None,
         newline=None, closefd=True, opener=None):
    """Open a file for async I/O on the running blazio. Signature mirrors
    aiofiles.open()/builtins.open(); returns an awaitable async-context-manager.

    ``buffering`` and ``opener`` are accepted for signature compatibility but
    rejected rather than silently ignored: reads and writes always go through
    the _CHUNK-sized buffer, and the open runs as an ev.FileOpen completion, not
    through a Python callable."""
    if buffering != -1:
        raise NotImplementedError("custom buffering is not supported")
    if opener is not None:
        raise NotImplementedError("opener is not supported")
    return _OpenContext(file, mode, encoding, errors, newline, closefd)
