import asyncio
import zioloop


def test_basic_coroutine():
    async def main():
        return 21 * 2

    loop = zioloop.EventLoop()
    try:
        assert loop.run_until_complete(main()) == 42
    finally:
        loop.close()


def test_gather_and_sleep0():
    async def worker(n):
        total = 0
        for _ in range(n):
            await asyncio.sleep(0)  # pure call_soon yield, no timer needed
            total += 1
        return total

    async def main():
        results = await asyncio.gather(*(worker(i) for i in range(1, 6)))
        return results

    loop = zioloop.EventLoop()
    try:
        assert loop.run_until_complete(main()) == [1, 2, 3, 4, 5]
    finally:
        loop.close()


def test_call_soon_ordering():
    order = []

    async def main():
        fut = loop.create_future()

        def cb(tag):
            order.append(tag)
            if len(order) == 3:
                fut.set_result(None)

        loop.call_soon(cb, "a")
        loop.call_soon(cb, "b")
        loop.call_soon(cb, "c")
        await fut

    loop = zioloop.EventLoop()
    try:
        loop.run_until_complete(main())
    finally:
        loop.close()
    assert order == ["a", "b", "c"], order


def test_policy_run():
    async def main():
        await asyncio.sleep(0)
        return "ok"

    asyncio.set_event_loop_policy(zioloop.EventLoopPolicy())
    try:
        assert asyncio.run(main()) == "ok"
    finally:
        asyncio.set_event_loop_policy(None)


if __name__ == "__main__":
    test_basic_coroutine()
    print("basic coroutine: ok")
    test_gather_and_sleep0()
    print("gather + sleep(0): ok")
    test_call_soon_ordering()
    print("call_soon ordering: ok")
    test_policy_run()
    print("policy + asyncio.run: ok")
    print("ALL PASSED")
