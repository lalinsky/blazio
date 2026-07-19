"""The native Handle must be GC-tracked so reference cycles routed through it
are collectable (matching asyncio.Handle). Without tp_traverse/tp_clear these
would leak."""

import gc
import weakref

import zioloop


def test_handle_is_gc_tracked():
    loop = zioloop.EventLoop()
    try:
        h = loop.call_soon(lambda: None)
        assert gc.is_tracked(h), "Handle should be GC-tracked"
        h.cancel()
    finally:
        loop.close()


def test_cycle_through_handle_is_collected():
    loop = zioloop.EventLoop()
    try:
        def cb(container):
            pass

        class Sentinel:
            pass

        s = Sentinel()
        wr = weakref.ref(s)
        container = [s]
        h = loop.call_soon(cb, container)
        container.append(h)  # cycle: h -> args tuple -> container -> h (and -> s)

        loop.call_soon(loop.stop)
        loop.run_forever()  # drain h so the ready queue no longer holds it

        del h, container, s  # only the reference cycle keeps the sentinel alive
        gc.collect()
        assert wr() is None, "handle leaked: cycle not collected (missing tp_traverse?)"
    finally:
        loop.close()


def test_no_leak_under_churn():
    loop = zioloop.EventLoop()
    try:
        gc.collect()
        before = len(gc.get_objects())

        async def main():
            import asyncio
            for _ in range(2000):
                await asyncio.sleep(0)

        loop.run_until_complete(main())
        del main
        gc.collect()
        after = len(gc.get_objects())
        # Allow a little slack for interpreter caches; a real leak would be ~2000+.
        assert after - before < 200, f"possible leak: grew by {after - before} objects"
    finally:
        loop.close()


if __name__ == "__main__":
    test_handle_is_gc_tracked()
    print("handle is GC-tracked: ok")
    test_cycle_through_handle_is_collected()
    print("cycle through handle collected: ok")
    test_no_leak_under_churn()
    print("no leak under churn: ok")
    print("ALL PASSED")
