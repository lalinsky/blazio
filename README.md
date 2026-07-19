# zioloop

A fast [asyncio] event loop for CPython, backed by **[zio.ev]** — the low-level,
completion-based event loop from [zio] (io_uring on Linux, epoll/kqueue/IOCP
elsewhere). Think [uvloop], but on zio.ev instead of libuv, with the goal of
real async **file** I/O that asyncio and uvloop don't offer.

> Status: early spike. Runs real coroutines, `gather`, `sleep`, and `wait_for`
> on zio.ev today. Sockets and async files are next. See the roadmap below.

## Why

- **Fast.** zio.ev is a modern completion-based loop with an io_uring backend,
  and the callback path is a native (Zig) `Handle`. Driven by `wrk` on a
  keep-alive HTTP server it does **~2x uvloop req/s with ~half the median
  latency**, and its **steady-state p99 tail is far lower** under many
  connections (12ms vs 520ms at 500 conns); **~2.75x uvloop on callback
  dispatch** (see Benchmarks below).
- **Async file I/O.** zio.ev exposes true io_uring file operations. asyncio has
  none (thread-pool fakes via `aiofiles`); uvloop inherits libuv's thread-pool
  model. This is zioloop's differentiator.
- **Showcases zio.ev standalone.** It uses only the `zio.ev` loop — none of the
  zio fiber runtime — proving the event loop is useful as an embeddable library
  on its own.

## Design

- **Single-threaded on the GIL thread.** We drive `ev.Loop.tick()` ourselves on
  the Python thread while holding the GIL, so I/O completion callbacks touch
  CPython directly — no cross-thread marshaling on the hot path. This matches
  asyncio's one-thread-per-loop model.
- **Hot path in Zig, glue in Python.** The Zig extension (`_zioloop`) implements
  the parts that run per-callback and per-I/O: `call_soon`, `call_later`, the
  ready-queue drain, `run_forever`, and (soon) `sock_*`. The `EventLoop`
  subclass in Python adds the once-per-run glue (`run_until_complete`,
  `create_task`, `create_future`, exception handling).
- **Reuses asyncio's Future/Task.** They drive themselves entirely through the
  native `call_soon`, so we don't reimplement coroutine stepping.

## Usage

```python
import asyncio
import zioloop

asyncio.set_event_loop_policy(zioloop.EventLoopPolicy())

async def main():
    await asyncio.sleep(0.1)
    print("hello from zio.ev")

asyncio.run(main())
```

## Build

Requires Zig 0.16, CPython 3.12 dev headers, and a checkout of [zio] at `../zio`.

```bash
zig build -Doptimize=ReleaseFast    # produces python/zioloop/_zioloop.so
PYTHONPATH=python python3 -m pytest tests/
```

See [DEVELOPMENT.md](DEVELOPMENT.md) for details.

## Benchmarks

Early micro-benchmarks on Linux (io_uring backend), CPython 3.12, `ReleaseFast`.
Numbers are relative; run them yourself with `bench/` (see DEVELOPMENT.md).

**Callback dispatch** (`call_soon`/s, single loop):

| asyncio | uvloop | rsloop | zioloop |
|--------:|-------:|-------:|--------:|
|  0.59M  | 1.52M  | 4.51M  |  4.19M  |

zioloop is ~2.75x uvloop here, neck-and-neck with rsloop (which edges it ~7%,
likely a handle freelist). The win comes from a native `Handle` (a C struct with
a `cancelled` field and a direct-call `_run`, versus reusing pure-Python
`asyncio.Handle`); it still copies the contextvars context per callback like
asyncio/uvloop do (verified in `tests/test_context.py`).

**HTTP keep-alive**, driven by `wrk` (external, compiled load generator), 1KB
response, server isolated in its own subprocess per loop (`bench/http_server.py`
+ `bench/bench_http.py`):

500 connections, 20s (steady state), 1KB response:

| loop    |  req/s | p50    | p90    | p99      |
|---------|-------:|-------:|-------:|---------:|
| asyncio | 27,576 | 17.5ms | 19.8ms |  22.6ms  |
| uvloop  | 36,591 | 13.2ms | 14.9ms | 520.6ms  |
| rsloop  | 17,774 | 26.0ms | 41.5ms | 575.0ms  |
| **zioloop** | **73,753** | **6.6ms** | **7.3ms** | **12.0ms** |

zioloop wins on throughput (**~2x uvloop**) *and* on every latency percentile.
The p99 gap is the striking part: the other two io_uring/completion loops carry
a ~0.5s tail at 500 connections while zioloop stays at 12ms. asyncio's tail is
low only because it runs at ~1/3 the throughput (nowhere near saturated).

Measurement notes:
- Use a **long enough run** (`DURATION=20`). At high concurrency a short (~5s)
  test reports a p99 dominated by connection-establishment ramp -- the server
  accepts one connection per loop iteration, so a 500-connection burst takes a
  moment to fully accept, and those first requests land in the tail. Over 20s
  that ramp is negligible and the steady-state tail (12ms) shows through. (Fixing
  the ramp itself -- draining the accept backlog / multishot accept -- is a
  to-do; it only affects connection setup, not steady state.)
- **rsloop** marshals each completion across a dedicated runtime thread; its own
  published TCP wins use a transport/streams path zioloop doesn't have yet.
- `bench/bench_tcp.py` additionally sweeps a raw `sock_*` echo with a threaded
  Python load generator (a partial bottleneck, so lower absolute numbers).

**aiohttp** (real framework on each loop, `wrk`; `bench/bench_http.py aiohttp_server.py`):

| conns | metric | asyncio | uvloop | rsloop | zioloop |
|------:|--------|--------:|-------:|-------:|--------:|
|   100 | req/s       | 18,462 | 23,097 | 19,557 | **20,960** |
|   500 | p99 latency | 37ms   | 625ms  | 30ms   | **38ms**   |

On the full aiohttp stack zioloop is **~0.91x uvloop** and above stock asyncio —
with a native (Zig) Transport (`src/module.zig`) delivering `data_received`
straight from the io_uring completion (no per-read coroutine), a synchronous-send
write fast path, and native flow control.

Why not the ~2x the loop shows elsewhere? **aiohttp is framework-bound, not
loop-bound.** Every isolated component is faster than uvloop — bare `call_soon`
2.8x, `future`+`await` 2.0x, `create_task`+`await` 1.5x, raw sock echo 2x, and a
transport-only HTTP server (native transport + a trivial Protocol, no framework;
`bench/proto_http_server.py`) **1.22x** (157k vs 129k req/s). But under aiohttp
~75% of per-request time is the framework's own Python (HTTP parse, routing,
response objects), identical on every loop — so *even uvloop only beats asyncio
by 27%* here, versus 2-3x on raw workloads. The loop's raw speed can't shine
through that. (We also do *fewer* syscalls per request than uvloop — io_uring
batches recvs into the `io_uring_enter` ~20:1.) zioloop still keeps the best tail
latency at 500 conns (38ms vs uvloop's 625ms p99).

## asyncio compatibility

zioloop runs a growing slice of real asyncio. Working today: coroutines/timers,
threads (`run_in_executor`, `to_thread`, `call_soon_threadsafe`), DNS
(`getaddrinfo`), the Transport/Protocol layer and `create_connection`/
`create_server`, and hence the **Streams API** (`asyncio.start_server`/
`open_connection`). **`aiohttp` server and client run unmodified.**

Not yet: **TLS/SSL**, subprocesses, UDP (`create_datagram_endpoint`), signal
handlers, and the readiness `add_reader` API. See
[docs/asyncio-compatibility.md](docs/asyncio-compatibility.md) for the full gap
analysis. Remaining priorities: SSL, then subprocess/UDP/signals and the
correctness items (loop close draining in-flight ops, asyncgen shutdown).

## Roadmap

- [x] M1: toolchain — Zig CPython extension over `ev.Loop`
- [x] M2: `call_soon` + ready-queue drain + `run_forever`; run real coroutines
- [x] M3: `call_later`/`call_at` via `ev.Timer`; `sleep`, `wait_for`
- [x] M4: `sock_recv`/`sock_sendall`/`sock_connect`/`sock_accept` via ev Net ops
- [x] M5: benchmarks vs uvloop/asyncio (callbacks, TCP) — see above
- [x] native C `Handle`, GC-tracked (~2.75x uvloop on callbacks; also lifts TCP)
- [x] true `sock_*` cancellation via a native `SockFuture` (C subclass of
  `asyncio.Future`); a cancelled op is aborted, not just abandoned
- [ ] M6: async file I/O API (the differentiator)
- [ ] later: SIGINT wakeup-fd, asyncgen finalization, transports/protocols, SSL,
  `create_server`/`create_connection`, subprocess, DNS

[asyncio]: https://docs.python.org/3/library/asyncio.html
[zio]: https://github.com/lalinsky/zio
[zio.ev]: https://github.com/lalinsky/zio/tree/main/src/ev
[uvloop]: https://github.com/MagicStack/uvloop
