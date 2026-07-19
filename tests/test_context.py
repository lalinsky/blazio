"""Verify contextvars propagation through the native Handle, so the callback
speed isn't coming from skipping the per-callback context copy."""

import asyncio
import contextvars

import zioloop

cv = contextvars.ContextVar("cv")


def test_call_soon_context_isolation():
    seen = []

    async def main():
        cv.set("outer")
        fut = loop.create_future()

        def cb():
            seen.append(cv.get())  # sees a copy of the current context
            cv.set("inner")  # must NOT leak back to the caller
            fut.set_result(None)

        loop.call_soon(cb)
        await fut
        seen.append(cv.get())  # still "outer" if the copy was isolated

    loop = zioloop.EventLoop()
    try:
        loop.run_until_complete(main())
    finally:
        loop.close()
    assert seen == ["outer", "outer"], seen


def test_explicit_context_is_used():
    ctx = contextvars.copy_context()
    ctx.run(cv.set, "explicit")
    seen = []

    async def main():
        cv.set("outer")
        fut = loop.create_future()

        def cb():
            seen.append(cv.get())
            fut.set_result(None)

        loop.call_soon(cb, context=ctx)  # run in the provided context
        await fut

    loop = zioloop.EventLoop()
    try:
        loop.run_until_complete(main())
    finally:
        loop.close()
    assert seen == ["explicit"], seen


def test_task_context_inheritance():
    async def child():
        return cv.get()

    async def main():
        cv.set("parent")
        return await asyncio.gather(child(), child())

    loop = zioloop.EventLoop()
    try:
        got = loop.run_until_complete(main())
    finally:
        loop.close()
    assert got == ["parent", "parent"], got


if __name__ == "__main__":
    test_call_soon_context_isolation()
    print("call_soon context isolation: ok")
    test_explicit_context_is_used()
    print("explicit context honored: ok")
    test_task_context_inheritance()
    print("task context inheritance: ok")
    print("ALL PASSED")
