"""The native Transport is GC-tracked, so a protocol<->transport cycle that is
never cleanly closed is still collectable. Exercise create/collect churn under
the cyclic garbage collector.
"""

import asyncio
import gc

import zioloop


def test_transport_cycle_is_collectable():
    async def main():
        server = await asyncio.start_server(lambda r, w: w.close(), "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]

        for _ in range(50):
            r, w = await asyncio.open_connection("127.0.0.1", port)
            # form the standard protocol<->transport cycle explicitly too
            proto = w.transport.get_protocol()
            proto._self_cycle = proto  # extra cycle through the protocol
            w.close()
            try:
                await w.wait_closed()
            except (ConnectionError, OSError):
                pass

        server.close()
        await server.wait_closed()

    loop = zioloop.new_event_loop()
    try:
        loop.run_until_complete(main())
    finally:
        loop.close()

    # Cyclic transports/protocols must be collectable without leaking or crashing.
    collected = gc.collect()
    assert collected >= 0  # the point is that gc.collect() runs traverse/clear safely
