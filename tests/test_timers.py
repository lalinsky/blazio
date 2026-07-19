import asyncio
import time

import zioloop


def test_sleep_duration():
    async def main():
        t0 = loop.time()
        await asyncio.sleep(0.05)
        return loop.time() - t0

    loop = zioloop.EventLoop()
    try:
        elapsed = loop.run_until_complete(main())
    finally:
        loop.close()
    assert 0.04 <= elapsed <= 0.3, elapsed


def test_sleep_returns_value():
    async def main():
        return await asyncio.sleep(0.01, result="done")

    loop = zioloop.EventLoop()
    try:
        assert loop.run_until_complete(main()) == "done"
    finally:
        loop.close()


def test_call_later_ordering():
    order = []

    async def main():
        fut = loop.create_future()
        loop.call_later(0.03, order.append, "c")
        loop.call_later(0.01, order.append, "a")
        loop.call_later(0.02, order.append, "b")
        loop.call_later(0.05, lambda: fut.set_result(None))
        await fut

    loop = zioloop.EventLoop()
    try:
        loop.run_until_complete(main())
    finally:
        loop.close()
    assert order == ["a", "b", "c"], order


def test_timeout_cancels_timer():
    # asyncio.wait_for arms a timer and cancels it when the coro finishes first.
    async def quick():
        await asyncio.sleep(0.01)
        return 7

    async def main():
        return await asyncio.wait_for(quick(), timeout=5.0)

    loop = zioloop.EventLoop()
    try:
        assert loop.run_until_complete(main()) == 7
    finally:
        loop.close()


def test_wait_for_timeout_fires():
    async def slow():
        await asyncio.sleep(5.0)

    async def main():
        try:
            await asyncio.wait_for(slow(), timeout=0.02)
        except asyncio.TimeoutError:
            return "timed_out"
        return "no"

    loop = zioloop.EventLoop()
    try:
        assert loop.run_until_complete(main()) == "timed_out"
    finally:
        loop.close()


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_") and callable(fn):
            fn()
            print(f"{name}: ok")
    print("ALL PASSED")
