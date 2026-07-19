# Development

## Layout

```
build.zig, build.zig.zon   Zig build; depends on ../zio (path dependency)
src/module.zig             The CPython extension (the native hot path)
python/zioloop/            Python package
  __init__.py              policy + public API
  _loop.py                 EventLoop subclass: asyncio-compat glue
  _zioloop.so              built extension (installed here by `zig build`)
tests/                     pytest-able tests (run with PYTHONPATH=python)
bench/                     throughput benchmarks vs uvloop/asyncio
```

## Prerequisites

- Zig 0.16
- CPython 3.12 development headers (`/usr/include/python3.12/Python.h`).
  Override the path with `-Dpython-include=...` if elsewhere.
- A checkout of [zio](https://github.com/lalinsky/zio) at `../zio`.

## Build

```bash
zig build                        # Debug
zig build -Doptimize=ReleaseFast # optimized (use this for benchmarks)
```

`zig build` installs the extension straight into `python/zioloop/_zioloop.so`,
so `PYTHONPATH=python python3 -c "import zioloop"` just works.

## Test

```bash
PYTHONPATH=python python3 tests/test_coro.py
PYTHONPATH=python python3 tests/test_timers.py
# or, with pytest:
PYTHONPATH=python python3 -m pytest tests/
```

## Benchmark

Benchmarks compare against uvloop, so use the venv that has it installed:

```bash
python3 -m venv .venv && .venv/bin/pip install uvloop
zig build -Doptimize=ReleaseFast
PYTHONPATH=python .venv/bin/python bench/bench_callbacks.py
```

## Architecture notes

- **Threading:** single-threaded on the Python/GIL thread. `run_forever` drains
  the ready queue, then calls `ev.Loop.tick(wait)`, blocking only when nothing
  is immediately runnable. Completion callbacks run inside `tick()` while we
  hold the GIL, so they call CPython directly.
- **Generic completion core:** every op's completion callback is the same
  shape, so the cancel/reap/resolve/value-lifetime logic lives once in
  `finishSockOp(fut, OpOutcome)`. Each op callback only converts its typed
  `getResult()` into an `OpOutcome` (`.ok`/`.err`/`.pending`) and frees its own
  storage; `.pending` models `sendall`'s partial-write re-arm.
- **SockFuture:** `sock_*` return a native `asyncio.Future` subclass built with
  `PyType_FromSpec` (base = `asyncio.Future`, `basicsize` = the base's
  `tp_basicsize` + one pointer, computed at import). The extra pointer is the
  op's `*ev.Completion`; `cancel()` uses it to abort the op, then chains to the
  base `Future.cancel` (fetched once at init). The completion callback nulls the
  pointer before freeing the op. Safe because the loop is single-threaded, so
  `cancel()` and the completion never run concurrently.
- **Native Handle:** `call_soon`, `call_later`, and `call_at` all create a
  native `Handle` (a C struct: callback/args/context/loop + a `cancelled` flag
  and a `when` value). The drain checks the flag and calls `runHandle` directly
  (no attribute lookup, no bound-method dispatch). It runs the callback inside
  its contextvars context via `PyContext_Enter/Exit`, routing ordinary
  exceptions to `loop.call_exception_handler` and propagating only
  SystemExit/KeyboardInterrupt.
- **Memory / refcounts:** the native ready queue holds strong refs to
  `Handle` objects. Each `sock_*` op owns a ref to its result Future until its
  completion callback resolves and releases it. Timer ops (`TimerOp`) are
  heap-allocated, hold a
  strong ref to their `TimerHandle`, and free themselves in their ev callback
  (safe: `finishCompletion` calls the callback last and never touches the
  completion again).

## Production readiness — verified vs uvloop, and remaining gaps

Checked against uvloop 0.22.1 sources. **Matching uvloop today:** contextvars
enter/exit via `PyContext_Enter/Exit` (not `context.run`); exceptions route so
that `KeyboardInterrupt`/`SystemExit` propagate and everything else goes to
`loop.call_exception_handler` with `{message, exception, handle}`; the ready
queue is drained by a snapshot count so callbacks scheduled mid-drain run next
iteration; the running handle is kept alive across its own callback; the native
`Handle` is GC-traversable; `call_soon`/`call_later`/`call_at` reject coroutine
objects (stdlib-compatible `TypeError`) and check the loop isn't closed.

**True `sock_*` cancellation — implemented, matching zio.ev's contract.** zio.ev
cancellation is *asynchronous*: `loop.cancel()` is a request, and the op's
completion still fires exactly once (with `Canceled` or its natural result).
zio's own consumer (`common.zig` `waitForIo`) honors this by waiting again for
the completion after requesting cancel (`loop.cancel(c); waiter.wait(.no_cancel)`)
before releasing the op. We model the same in asyncio terms.

`sock_*` are backed by a native `SockFuture` (a C subclass of `asyncio.Future`
with an extra region: the op's `*ev.Completion`, a `cancel_requested` flag, and
the cancel message). Its `cancel()` override does **not** resolve the future --
it calls `loop.cancel()` on the op and returns `True`, which makes asyncio's
`Task` stay suspended (`Task.cancel` leaves the task waiting when
`_fut_waiter.cancel()` returns `True`). The future is resolved only when the op's
completion callback fires: as `CancelledError` if cancel was requested, else with
the result. So **the await exits only after the callback runs** -- the op is
fully reaped before the coroutine regains control, so any `close()` it then does
is unconditionally safe. This is the direct analog of `waitForIo`'s post-cancel
wait. (Contrast uvloop, which resolves cancellation immediately -- it can, because
epoll `remove_reader` is *synchronous*; a completion backend cannot.)

Verified in `tests/test_cancel.py`: a cancelled `recv` provably does not consume
bytes that arrive afterward, and a task blocked in `recv` cancels cleanly.

**The cancellation protocol, and why `sock_recv`/`sock_sendall` are coroutines.**
With a completion backend, `loop.cancel()` only *requests* cancellation and
returns; the op stays outstanding until its completion fires on a later tick
(zio guarantees it fires, with `ECANCELED` or its natural result). io_uring
`fget()`s the fd at *submission*, pinning the file — so once an op is submitted,
a later `close(fd)` is safe (the op runs on the pinned file). The danger is an
op that is submitted *after* its fd was closed: it would hit `EBADF`, or worse
read a *reused* fd. That could happen if the app got control back holding an op
whose SQE was prepared (`loop.add`) but not yet flushed to the kernel, and it
closed the fd before the next tick. To make that impossible, `sock_recv`/
`sock_sendall` are coroutines (like asyncio/uvloop), not future-returning: no op
exists until the coroutine is awaited, and awaiting immediately suspends the
task so the loop flushes the SQE (pinning the fd) before the app can regain
control. Confirmed: with this change the `EBADF` path no longer triggers even in
the debug build.

**Real gaps still to close for production:**

1. **SIGINT / Ctrl-C.** uvloop installs a self-pipe via `signal.set_wakeup_fd`
   on the main thread so a signal wakes a blocking poll. We don't, so ^C won't
   interrupt a loop blocked in `tick()` until other I/O/timer activity wakes it.
3. **Async-generator finalization.** `shutdown_asyncgens` is a no-op and we
   don't install `sys.set_asyncgen_hooks`, so `async def` generators aren't
   guaranteed to be aclosed at loop shutdown.
4. **`sock_sendall` fast path.** uvloop tries one synchronous `send` before
   registering the op; we always go async (one extra completion per send).
5. **`sock_connect` DNS.** We resolve hostnames with a synchronous
   `socket.getaddrinfo` (briefly blocks the loop); should route through ev's
   async DNS.
6. **No transports/protocols, SSL, `create_server`/`create_connection`,
   subprocess, or signal handlers yet.**

## Known rough edges (spike-stage)

- The `Loop` object itself is not GC-tracked; its ready queue holds handle refs
  in a C array the collector can't see. A loop dropped while handles are still
  queued would leak (unusual: loops are long-lived and explicitly closed, and
  `close()` drops queued handles). GC-tracking the Loop is a possible follow-up.
- Timers pending at `close()` leak their `TimerOp` + handle ref (rare: normal
  `sleep`/`wait_for` timers complete or are skipped-on-fire). Track live
  `TimerOp`s to fix.
- `get_debug()` is always False; `set_debug()` is a no-op.
- No `sock_*`, transports, SSL, subprocess, signals, or DNS yet.
