"""UDP via create_datagram_endpoint, reusing the stdlib datagram transport on
our add_reader/add_writer."""

import asyncio
import sys

import pytest

import blazio

pytestmark = pytest.mark.skipif(
    sys.platform == "win32",
    reason="UDP datagram transport needs readiness polling (unsupported on Windows)",
)


class Echo(asyncio.DatagramProtocol):
    def connection_made(self, transport):
        self.transport = transport

    def datagram_received(self, data, addr):
        self.transport.sendto(b"echo:" + data, addr)


class Collect(asyncio.DatagramProtocol):
    def __init__(self, fut):
        self.fut = fut

    def datagram_received(self, data, addr):
        if not self.fut.done():
            self.fut.set_result((data, addr))


def _run(factory):
    loop = blazio.new_event_loop()
    try:
        return loop.run_until_complete(factory(loop))
    finally:
        loop.close()


def test_connected_endpoint_roundtrip():
    async def run(loop):
        srv, _ = await loop.create_datagram_endpoint(Echo, local_addr=("127.0.0.1", 0))
        port = srv.get_extra_info("sockname")[1]
        fut = loop.create_future()
        cli, _ = await loop.create_datagram_endpoint(
            lambda: Collect(fut), remote_addr=("127.0.0.1", port))
        cli.sendto(b"hello")  # connected: no address
        data, _ = await asyncio.wait_for(fut, 5)
        cli.close()
        srv.close()
        return data

    assert _run(run) == b"echo:hello"


def test_unconnected_sendto_with_addr():
    async def run(loop):
        srv, _ = await loop.create_datagram_endpoint(Echo, local_addr=("127.0.0.1", 0))
        port = srv.get_extra_info("sockname")[1]
        fut = loop.create_future()
        cli, _ = await loop.create_datagram_endpoint(
            lambda: Collect(fut), local_addr=("127.0.0.1", 0))
        cli.sendto(b"world", ("127.0.0.1", port))
        data, addr = await asyncio.wait_for(fut, 5)
        cli.close()
        srv.close()
        return data

    assert _run(run) == b"echo:world"


def test_sock_type_validation():
    import socket

    async def run(loop):
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            import pytest
            with pytest.raises(ValueError):
                await loop.create_datagram_endpoint(Echo, sock=s)
        finally:
            s.close()

    _run(run)
