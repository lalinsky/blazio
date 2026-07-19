"""The Streams API (asyncio.start_server / open_connection) and the raw
Protocol/Transport contract, built on our transports. This is the ecosystem
surface: if these work, most asyncio networking code does."""

import asyncio

import zioloop


def test_streams_echo():
    async def handle(reader, writer):
        while True:
            data = await reader.read(4096)
            if not data:
                break
            writer.write(data)
            await writer.drain()
        writer.close()
        await writer.wait_closed()

    async def main():
        server = await asyncio.start_server(handle, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]

        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        for msg in (b"hello", b"world", b"x" * 100_000):
            writer.write(msg)
            await writer.drain()
            got = b""
            while len(got) < len(msg):
                chunk = await reader.read(len(msg) - len(got))
                assert chunk, "unexpected EOF"
                got += chunk
            assert got == msg, (len(got), len(msg))

        writer.close()
        await writer.wait_closed()
        server.close()
        await server.wait_closed()
        return "ok"

    asyncio.set_event_loop_policy(zioloop.EventLoopPolicy())
    try:
        assert asyncio.run(main()) == "ok"
    finally:
        asyncio.set_event_loop_policy(None)


def test_protocol_transport_contract():
    events = []

    class Echo(asyncio.Protocol):
        def connection_made(self, transport):
            self.transport = transport
            events.append("made")

        def data_received(self, data):
            events.append(("data", bytes(data)))
            self.transport.write(data)

        def eof_received(self):
            events.append("eof")
            return False

        def connection_lost(self, exc):
            events.append("lost")

    async def main():
        loop = asyncio.get_running_loop()
        server = await loop.create_server(Echo, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]

        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(b"ping")
        await writer.drain()
        assert await reader.readexactly(4) == b"ping"
        writer.write_eof()
        # server echoes nothing more; close client
        writer.close()
        await writer.wait_closed()
        server.close()
        await server.wait_closed()
        return "ok"

    asyncio.set_event_loop_policy(zioloop.EventLoopPolicy())
    try:
        assert asyncio.run(main()) == "ok"
    finally:
        asyncio.set_event_loop_policy(None)
    assert "made" in events and ("data", b"ping") in events


def test_serve_forever_cancellable():
    async def handle(reader, writer):
        writer.close()

    async def main():
        server = await asyncio.start_server(handle, "127.0.0.1", 0)
        task = asyncio.ensure_future(server.serve_forever())
        await asyncio.sleep(0.05)
        assert server.is_serving()
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        return "ok"

    asyncio.set_event_loop_policy(zioloop.EventLoopPolicy())
    try:
        assert asyncio.run(main()) == "ok"
    finally:
        asyncio.set_event_loop_policy(None)


if __name__ == "__main__":
    test_streams_echo()
    print("streams echo (start_server/open_connection): ok")
    test_protocol_transport_contract()
    print("protocol/transport contract: ok")
    test_serve_forever_cancellable()
    print("serve_forever cancellable: ok")
    print("ALL PASSED")
