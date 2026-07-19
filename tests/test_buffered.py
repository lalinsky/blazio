"""Native BufferedProtocol support: when the protocol implements get_buffer/
buffer_updated, the transport recvs straight into the protocol's buffer (no
per-read bytes allocation). This is also what lets SSLProtocol plug in directly.
"""

import asyncio

import zioloop


class BufferedEcho(asyncio.BufferedProtocol):
    def connection_made(self, transport):
        self.transport = transport
        self.buffer = bytearray(65536)
        self.get_buffer_calls = 0

    def get_buffer(self, sizehint):
        self.get_buffer_calls += 1
        return self.buffer

    def buffer_updated(self, nbytes):
        self.transport.write(self.buffer[:nbytes])  # slice copies


def test_buffered_protocol_echo():
    result = {}

    class Server(BufferedEcho):
        def connection_made(self, transport):
            super().connection_made(transport)
            result["server"] = self

    async def main(loop):
        srv = await loop.create_server(Server, "127.0.0.1", 0)
        port = srv.sockets[0].getsockname()[1]
        reader, writer = await asyncio.open_connection("127.0.0.1", port)

        writer.write(b"hello buffered")
        await writer.drain()
        assert await reader.readexactly(14) == b"hello buffered"

        big = b"z" * 500000  # forces many recvs into the same buffer
        writer.write(big)
        await writer.drain()
        assert await reader.readexactly(len(big)) == big

        writer.close()
        srv.close()
        await srv.wait_closed()
        return result["server"].get_buffer_calls

    loop = zioloop.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        calls = loop.run_until_complete(main(loop))
    finally:
        loop.close()
        asyncio.set_event_loop(None)
    assert calls >= 2  # the buffered path was actually exercised
