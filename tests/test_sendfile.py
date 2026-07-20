"""sock_sendfile over the native ev.NetSendFile completion."""

import asyncio
import os
import socket
import sys
import tempfile

import pytest

import blazio

pytestmark = pytest.mark.skipif(
    sys.platform == "win32", reason="sock_sendfile is stubbed out on Windows"
)


async def _echo_collect(loop, sock, out):
    conn, _ = await loop.sock_accept(sock)
    while True:
        chunk = await loop.sock_recv(conn, 262144)
        if not chunk:
            break
        out.extend(chunk)
    conn.close()


def _run(coro_factory):
    loop = blazio.new_event_loop()
    try:
        return loop.run_until_complete(coro_factory(loop))
    finally:
        loop.close()


@pytest.fixture
def datafile():
    data = bytes(range(256)) * 5000  # ~1.28MB, larger than the send buffers
    tf = tempfile.NamedTemporaryFile(delete=False)
    tf.write(data)
    tf.close()
    yield tf.name, data
    os.unlink(tf.name)


def test_sock_sendfile_whole_file(datafile):
    path, data = datafile

    async def run(loop):
        lsock = socket.socket()
        lsock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        lsock.bind(("127.0.0.1", 0))
        lsock.listen()
        lsock.setblocking(False)
        port = lsock.getsockname()[1]
        received = bytearray()
        server = loop.create_task(_echo_collect(loop, lsock, received))

        csock = socket.socket()
        csock.setblocking(False)
        await loop.sock_connect(csock, ("127.0.0.1", port))
        with open(path, "rb") as f:
            sent = await loop.sock_sendfile(csock, f)
        csock.close()
        await server
        lsock.close()
        return sent, bytes(received)

    sent, received = _run(run)
    assert sent == len(data)
    assert received == data


def test_sock_sendfile_offset_count(datafile):
    path, data = datafile
    offset, count = 1000, 50000

    async def run(loop):
        lsock = socket.socket()
        lsock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        lsock.bind(("127.0.0.1", 0))
        lsock.listen()
        lsock.setblocking(False)
        port = lsock.getsockname()[1]
        received = bytearray()
        server = loop.create_task(_echo_collect(loop, lsock, received))

        csock = socket.socket()
        csock.setblocking(False)
        await loop.sock_connect(csock, ("127.0.0.1", port))
        with open(path, "rb") as f:
            sent = await loop.sock_sendfile(csock, f, offset=offset, count=count)
        csock.close()
        await server
        lsock.close()
        return sent, bytes(received)

    sent, received = _run(run)
    assert sent == count
    assert received == data[offset:offset + count]


def test_sock_sendfile_param_validation(datafile):
    path, _ = datafile

    async def run(loop):
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)  # not STREAM
        with open(path, "rb") as f:
            with pytest.raises(ValueError):
                await loop.sock_sendfile(sock, f)
        sock.close()
        tcp = socket.socket()
        with open(path, "rb") as f:
            with pytest.raises(ValueError):  # negative offset
                await loop.sock_sendfile(tcp, f, offset=-1)
            with pytest.raises(ValueError):  # non-positive count
                await loop.sock_sendfile(tcp, f, count=0)
        tcp.close()

    _run(run)
