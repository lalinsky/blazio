"""Error-handling and robustness: callback exceptions route to the loop's
exception handler, coroutine exceptions propagate, closed-loop use is rejected,
and a custom exception handler is honored."""

import asyncio

import zioloop


def test_callback_exception_goes_to_handler():
    caught = []

    def handler(loop, context):
        caught.append(context)

    loop = zioloop.EventLoop()
    loop.set_exception_handler(handler)
    try:
        def boom():
            raise ValueError("kaboom")

        loop.call_soon(boom)
        loop.call_soon(loop.stop)
        loop.run_forever()  # must NOT crash; boom() is reported, loop continues
    finally:
        loop.close()

    assert len(caught) == 1, caught
    ctx = caught[0]
    assert isinstance(ctx["exception"], ValueError)
    assert "message" in ctx and "handle" in ctx


def test_loop_survives_callback_exception():
    ran_after = []
    loop = zioloop.EventLoop()
    loop.set_exception_handler(lambda l, c: None)  # swallow
    try:
        loop.call_soon(lambda: (_ for _ in ()).throw(RuntimeError("x")))
        loop.call_soon(ran_after.append, "still here")
        loop.call_soon(loop.stop)
        loop.run_forever()
    finally:
        loop.close()
    assert ran_after == ["still here"]


def test_coroutine_exception_propagates():
    async def main():
        raise KeyError("nope")

    loop = zioloop.EventLoop()
    try:
        try:
            loop.run_until_complete(main())
        except KeyError as e:
            assert e.args == ("nope",)
        else:
            assert False, "expected KeyError"
    finally:
        loop.close()


def test_closed_loop_rejects_use():
    loop = zioloop.EventLoop()
    loop.close()
    for call in (
        lambda: loop.call_soon(lambda: None),
        lambda: loop.call_later(0.1, lambda: None),
        lambda: loop.run_forever(),
        lambda: loop.time(),
    ):
        try:
            call()
        except RuntimeError:
            pass
        else:
            assert False, f"expected RuntimeError from {call}"
    assert loop.is_closed()


def test_call_soon_rejects_coroutine():
    async def coro():
        return 1

    loop = zioloop.EventLoop()
    try:
        c = coro()
        try:
            for sched in (
                lambda: loop.call_soon(c),
                lambda: loop.call_later(0.1, c),
                lambda: loop.call_at(loop.time() + 0.1, c),
            ):
                try:
                    sched()
                except TypeError:
                    pass
                else:
                    assert False, "expected TypeError for coroutine callback"
        finally:
            c.close()  # avoid "never awaited" warning
    finally:
        loop.close()


def test_cancelled_callback_does_not_run():
    ran = []
    loop = zioloop.EventLoop()
    try:
        h = loop.call_soon(ran.append, "should-not-run")
        h.cancel()
        assert h.cancelled()
        loop.call_soon(loop.stop)
        loop.run_forever()
    finally:
        loop.close()
    assert ran == []


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_") and callable(fn):
            fn()
            print(f"{name}: ok")
    print("ALL PASSED")
