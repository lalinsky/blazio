# blazio

A drop-in [asyncio] event loop for CPython, backed by **[zio.ev]**, the
low-level, completion-based event loop from [zio] (io_uring on Linux, with
epoll/kqueue/IOCP backends elsewhere). Like [uvloop], but on zio.ev instead of
libuv, plus asynchronous **file** I/O that asyncio and uvloop don't have.

```python
import asyncio
import blazio

asyncio.set_event_loop_policy(blazio.EventLoopPolicy())

async def main():
    reader, writer = await asyncio.open_connection("example.com", 80)
    writer.write(b"GET / HTTP/1.0\r\nHost: example.com\r\n\r\n")
    await writer.drain()
    print(await reader.read())
    writer.close()

asyncio.run(main())
```

Setting the policy is all that's required; the rest of your program uses the
standard `asyncio` API unchanged.

> **Status.** blazio implements most of the asyncio event-loop interface and
> passes its own test suite, but it is young and has not seen production use.
> It is developed and tested on Linux (io_uring). Treat it as experimental.

## Why it exists

- **Async file I/O.** zio.ev does real asynchronous file operations. asyncio has
  none (`aiofiles` and friends fake it with a thread pool) and uvloop inherits
  libuv's thread-pool model. `blazio.open()` is an `aiofiles`-compatible file
  API over zio.ev's completions.
- **Speed.** The hot path (callback dispatch, ready-queue drain, socket and file
  ops) is a native Zig extension over zio.ev. See [Benchmarks](#benchmarks).
- **Standalone zio.ev.** It uses only the `zio.ev` loop, not the zio fiber
  runtime, so it doubles as an example of embedding zio.ev on its own.

## Requirements

- [Zig] 0.16
- CPython 3.12 development headers (the build defaults to
  `/usr/include/python3.12`; override with `-Dpython-include=...`)
- A checkout of [zio] at `../zio` (a path dependency in `build.zig.zon`)
- Linux with a recent enough kernel for io_uring is the tested configuration

## Build

```bash
zig build -Doptimize=ReleaseFast
```

This compiles the extension straight into `python/blazio/_blazio.so`, so with
`python/` on the path the package imports directly:

```bash
PYTHONPATH=python python3 -c "import blazio"
```

## Test

The tests are plain `pytest` and run against the built extension:

```bash
zig build
PYTHONPATH=python python3 -m pytest tests/
```

## What works

The following are implemented and covered by tests:

- **Coroutines, tasks, and timers:** `call_soon`, `call_later`/`call_at`,
  `sleep`, `wait_for`, `gather`, and the rest of asyncio's own task machinery.
- **TCP:** `create_connection`, `create_server`, and the streams API
  (`asyncio.open_connection` / `asyncio.start_server`), with a native
  Transport/Protocol path, `BufferedProtocol` support, and flow control.
- **TLS:** `ssl=` on both `create_connection` and `create_server`, via the
  standard library's `SSLProtocol`.
- **UDP:** `create_datagram_endpoint`.
- **Subprocesses:** `subprocess_exec` / `subprocess_shell` and the pipe
  transports; children are reaped with zio.ev's `waitid` completion rather than
  a `SIGCHLD` watcher.
- **Low-level sockets:** `sock_recv`, `sock_sendall`, `sock_connect`,
  `sock_accept`, `sock_sendfile`, with proper cancellation.
- **Readiness callbacks:** `add_reader` / `add_writer` / `remove_*`.
- **Threads:** `run_in_executor`, `to_thread`, and `call_soon_threadsafe`
  (the loop releases the GIL around the blocking poll).
- **Signals** (Unix): `add_signal_handler` / `remove_signal_handler`, and
  Ctrl-C.
- **Name resolution:** `getaddrinfo` / `getnameinfo` (run in the executor, as
  stock asyncio does, with a fast path for numeric addresses).
- **Async files:** `blazio.open()`, an `aiofiles`-compatible API (text and
  binary, positional and streaming, over zio.ev file completions).
- **Async generators** are finalized on shutdown, and closing the loop drains
  in-flight transports.

### Not (yet) supported

- Only CPython **3.12** is built and tested.
- **Linux/io_uring** is the tested backend. zio.ev has other backends, but
  blazio has not been validated on them.
- **Unix-domain** `create_unix_connection` / `create_unix_server` are not
  implemented, and AF_UNIX datagram endpoints raise `NotImplementedError`.
- Debug mode is a no-op (`get_debug()` always returns `False`).

## Benchmarks

Measured on one Linux machine (io_uring backend, CPython 3.12, `ReleaseFast`);
run `benchmarks/` to reproduce. Each HTTP figure is a 20 s `wrk` run after a 30 s
settle, against stock asyncio and [uvloop].

Both benchmarks use the Transport/Protocol layer, since that's what real servers
(uvicorn, aiohttp, asyncio streams) run on. The low-level `loop.sock_*` API is a
separate path the loops optimize very differently, so it isn't benchmarked here.

**1. HTTP via transports, no framework** (`benchmarks/mini_http_server.py`, a minimal
`Protocol` that writes a fixed 1 KB response, driven by `wrk`, 100 connections):

| loop    |    req/s | p50    | p90    |
|---------|---------:|-------:|-------:|
| asyncio |  101,428 | 0.91ms | 1.03ms |
| uvloop  |  127,036 | 0.74ms | 0.81ms |
| blazio |  144,781 | 0.64ms | 0.88ms |

blazio is 1.14x uvloop here, no framework in the path. At 500 connections it's
~120k vs uvloop's ~111k. blazio leads on throughput and median; at p90 the two
are within a fraction of a millisecond.

**2. uvicorn (ASGI)** (`benchmarks/uvicorn_server.py`, `httptools` parser, `wrk`, 100
connections):

| loop    |   req/s | p50    | p90    |
|---------|--------:|-------:|-------:|
| asyncio |  23,501 | 4.02ms | 4.27ms |
| uvloop  |  41,596 | 2.29ms | 2.35ms |
| blazio |  48,274 | 1.74ms | 2.53ms |

1.16x uvloop. Most of each request is now framework Python (HTTP parsing, ASGI
plumbing), the same on every loop, so all three drop sharply from the
no-framework numbers above and the margin between loops stays about the same.

So on transport-based HTTP, with or without a framework, blazio runs about
1.15x uvloop.

## How it works

blazio runs single-threaded on the Python/GIL thread. It drives
`ev.Loop.tick()` directly, so I/O completion callbacks run while the GIL is held
and touch CPython objects without any cross-thread marshaling. This matches
asyncio's one-loop-per-thread model.

The per-callback and per-I/O hot path lives in the Zig extension
(`src/module.zig`): `call_soon`, the ready-queue drain, `run_forever`, the
`sock_*` operations, the file operations, and a native Transport. The
once-per-run glue (`run_until_complete`, `create_task`, `create_future`,
exception handling, and the higher-level `create_connection`/`create_server`
coroutines) is ordinary Python in `python/blazio/`, reusing asyncio's own
`Future` and `Task`, which drive themselves through the native `call_soon`.

## License

MIT. See [LICENSE](LICENSE).

[asyncio]: https://docs.python.org/3/library/asyncio.html
[zio]: https://github.com/lalinsky/zio
[zio.ev]: https://github.com/lalinsky/zio/tree/main/src/ev
[uvloop]: https://github.com/MagicStack/uvloop
[Zig]: https://ziglang.org/
