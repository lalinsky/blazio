"""Async-generator finalization: sys.set_asyncgen_hooks tracking + a working
shutdown_asyncgens (called by asyncio.run on teardown)."""

import asyncio
import gc

import zioloop


def test_shutdown_asyncgens_finalizes():
    cleaned = []
    held = []

    async def gen():
        try:
            yield 1
            yield 2
        finally:
            cleaned.append("closed")

    async def main():
        g = gen()
        assert await g.__anext__() == 1  # firstiter -> tracked, suspended
        held.append(g)                    # keep alive & unclosed

    asyncio.set_event_loop_policy(zioloop.EventLoopPolicy())
    try:
        asyncio.run(main())  # runs shutdown_asyncgens on teardown
    finally:
        asyncio.set_event_loop_policy(None)
    assert cleaned == ["closed"]


def test_finalizer_hook_on_gc():
    cleaned = []

    async def gen():
        try:
            yield 1
        finally:
            cleaned.append("closed")

    async def main():
        g = gen()
        await g.__anext__()
        del g
        gc.collect()          # drop -> finalizer hook schedules aclose()
        await asyncio.sleep(0.05)

    asyncio.set_event_loop_policy(zioloop.EventLoopPolicy())
    try:
        asyncio.run(main())
    finally:
        asyncio.set_event_loop_policy(None)
    assert cleaned == ["closed"]
