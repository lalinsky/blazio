"""The loop releases the GIL around the blocking poll, so real threads run
concurrently with it: run_in_executor, asyncio.to_thread, and a raw
call_soon_threadsafe from another thread all work (they'd deadlock if the loop
held the GIL while blocked)."""

import asyncio
import threading
import time

import zioloop


def test_run_in_executor_blocking_call():
    def blocking(x):
        time.sleep(0.1)  # real blocking sleep in a thread; loop must be free
        return x * 2

    async def main():
        loop = asyncio.get_running_loop()
        # The loop is otherwise idle (blocked in poll); the executor thread must
        # still run and deliver the result. Deadlocks if the GIL isn't released.
        return await loop.run_in_executor(None, blocking, 21)

    loop = zioloop.EventLoop()
    try:
        assert loop.run_until_complete(main()) == 42
    finally:
        loop.close()


def test_to_thread():
    async def main():
        return await asyncio.to_thread(lambda: sum(range(1000)))

    loop = zioloop.EventLoop()
    try:
        assert loop.run_until_complete(main()) == 499500
    finally:
        loop.close()


def test_call_soon_threadsafe_from_thread():
    async def main():
        loop = asyncio.get_running_loop()
        fut = loop.create_future()

        def worker():
            time.sleep(0.05)
            # From a separate thread with no running-loop context: must schedule
            # onto the loop and wake it out of its blocking poll.
            loop.call_soon_threadsafe(fut.set_result, "from-thread")

        threading.Thread(target=worker).start()
        return await fut

    loop = zioloop.EventLoop()
    try:
        assert loop.run_until_complete(main()) == "from-thread"
    finally:
        loop.close()


def test_many_concurrent_executor_calls():
    async def main():
        loop = asyncio.get_running_loop()
        results = await asyncio.gather(
            *(loop.run_in_executor(None, lambda i=i: i * i) for i in range(20))
        )
        return results

    loop = zioloop.EventLoop()
    try:
        assert loop.run_until_complete(main()) == [i * i for i in range(20)]
    finally:
        loop.close()


if __name__ == "__main__":
    test_run_in_executor_blocking_call()
    print("run_in_executor blocking call: ok")
    test_to_thread()
    print("asyncio.to_thread: ok")
    test_call_soon_threadsafe_from_thread()
    print("call_soon_threadsafe from thread: ok")
    test_many_concurrent_executor_calls()
    print("many concurrent executor calls: ok")
    print("ALL PASSED")
