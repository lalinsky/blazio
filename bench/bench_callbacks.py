"""Callback-dispatch throughput: how many call_soon+drain cycles per second.

This is the one axis M1-M3 already supports (no sockets). It measures the
native hot path (call_soon -> ready queue -> drain) against stock asyncio and
uvloop. Run with the project venv:

    PYTHONPATH=python .venv/bin/python bench/bench_callbacks.py
"""

import time
import gc


def bench_call_soon(make_loop, n=2_000_000):
    loop = make_loop()
    count = 0

    def cb():
        nonlocal count
        count += 1
        if count < n:
            loop.call_soon(cb)
        else:
            loop.stop()

    gc.collect()
    loop.call_soon(cb)
    t0 = time.perf_counter()
    loop.run_forever()
    dt = time.perf_counter() - t0
    loop.close()
    return n / dt


def make_asyncio():
    import asyncio
    return asyncio.new_event_loop()


def make_uvloop():
    import uvloop
    return uvloop.new_event_loop()


def make_rsloop():
    import rsloop
    return rsloop.new_event_loop()


def make_zioloop():
    import zioloop
    return zioloop.EventLoop()


def main():
    loops = [
        ("asyncio", make_asyncio),
        ("uvloop", make_uvloop),
        ("rsloop", make_rsloop),
        ("zioloop", make_zioloop),
    ]
    results = {}
    for name, factory in loops:
        try:
            # warmup + measure best of 3
            best = 0.0
            for _ in range(3):
                best = max(best, bench_call_soon(factory))
            results[name] = best
            print(f"{name:10s} {best:14,.0f} call_soon/s")
        except Exception as e:  # noqa: BLE001
            print(f"{name:10s} FAILED: {e!r}")

    z = results.get("zioloop")
    for peer in ("uvloop", "rsloop", "asyncio"):
        if z and peer in results:
            print(f"zioloop vs {peer}: {z / results[peer]:.2f}x")


if __name__ == "__main__":
    main()
