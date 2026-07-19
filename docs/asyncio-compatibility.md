# asyncio compatibility — gap analysis

What's missing before zioloop can claim to be a drop-in `asyncio` event loop
(the way uvloop is). Audited against `asyncio.AbstractEventLoop` in CPython
3.12 and against what real programs and the asyncio test suite actually use.

Legend: **S/M/L** = rough effort (small/medium/large). "Completion-backend
note" = how the feature maps onto zio.ev (completion model), where that differs
from asyncio's usual readiness (epoll) assumptions.

## Where we are

zioloop today is a correct **single-threaded coroutine loop** with timers and
hand-rolled low-level sockets. You can run:

- `asyncio.run(coro())`, `run_until_complete`, `run_forever`/`stop`
- `call_soon` / `call_later` / `call_at`, `create_task`, `create_future`,
  `gather`, `wait_for`, `asyncio.sleep`
- `loop.sock_recv` / `sock_sendall` / `sock_connect` / `sock_accept`
  (with true, deferred cancellation)
- the exception-handler API, task factory, the event-loop policy

That is enough to write a raw-socket server by hand (our benchmarks do). It is
**not** enough for the ecosystem: `asyncio.start_server`/`open_connection`,
`aiohttp`, database drivers, `run_in_executor`, subprocesses, and TLS all fail.

## Tier 0 — threading model (blocks everything threaded)

### 0.1 GIL release around the blocking wait — **DONE**

Previously `run_forever` held the GIL during the blocking `tick()`, so no other
Python thread could run while the loop was idle (`run_in_executor` deadlocked,
`call_soon_threadsafe` couldn't enqueue). Fixed by a new zio.ev loop option
**`do_not_call_callbacks`**: with it, `tick()` does the poll + all bookkeeping
but touches no Python and calls no callbacks — it queues finished completions
instead. `run_forever` now releases the GIL (`PyEval_SaveThread`) around the
blocking `tick(true)`, reacquires it, then drains the queued completions
(`loop.nextDispatched()`) and invokes their callbacks itself with the GIL held.
This is cleaner than uvloop's approach (one release/acquire per iteration, not
per callback). Verified by `tests/test_threads.py`; zero I/O regression.

## Tier 1 — critical (most real programs need these)

### 1.1 `call_soon_threadsafe` — **DONE**
Native: `call_soon` + `ev.Loop.wake()` (thread-safe, breaks the blocking poll).
The ready-queue append is GIL-protected (the calling thread holds the GIL).

### 1.2 `run_in_executor` / `set_default_executor` — **DONE**
Python on top of `concurrent.futures.ThreadPoolExecutor` +
`asyncio.futures.wrap_future` (which marshals back via `call_soon_threadsafe`).
`shutdown_default_executor` now actually shuts the pool down.
`asyncio.to_thread` works. Verified by `tests/test_threads.py`.

### 1.3 `getaddrinfo` / `getnameinfo` — **DONE**
Both run the blocking resolver through `run_in_executor`, like stock asyncio.
`create_connection` uses `getaddrinfo`. (Routing through zio.ev's native async
DNS instead is a possible optimization.)

### 1.4 Transport/Protocol layer + `create_connection` / `create_server` — **DONE (the keystone)**
Implemented in `python/zioloop/_transport.py`: a `_SockTransport` built on the
completion `sock_recv`/`sock_sendall` ops (a read-loop task + a write-loop task),
with read-side pause/resume and write-side high/low-water flow control, plus a
`_Server` (accept loop, `serve_forever`, `wait_closed`, async context manager).
`create_connection`/`create_server` on the loop wire them up — no `add_reader`.
**Verified:** the Streams API (`asyncio.start_server`/`open_connection`) echoes a
100KB payload (`tests/test_streams.py`), and — the real proof — **`aiohttp`
server *and* client run unmodified on zioloop** (real HTTP JSON round-trip).
Remaining refinements: the `BufferedProtocol` fast path
(`get_buffer`/`buffer_updated`), and multi-address / dual-stack binding.

### 1.5 SSL / `start_tls` — **L**
Missing. No HTTPS, no TLS servers/clients. Requires an SSL transport that wraps
a base transport and drives an `ssl.MemoryBIO` handshake. Depends on §1.4.
Large and fiddly (renegotiation, `start_tls` on a live transport).

## Tier 2 — important (common, not universal)

### 2.1 Signals: `add_signal_handler` / `remove_signal_handler` + SIGINT wakeup — **M**
Missing. Graceful shutdown (SIGTERM/SIGINT handlers) and Ctrl-C interrupting a
blocked loop. `asyncio.run` installs SIGINT handling. **Completion-backend
note:** needs the `signal.set_wakeup_fd` self-pipe (tracked as task #9) plus
mapping handlers through `call_soon_threadsafe`. zio.ev also has native signal
support that could back this.

### 2.2 Subprocess: `subprocess_exec` / `subprocess_shell` — **L**
Missing. `asyncio.create_subprocess_exec/shell` and anything spawning
processes. Needs a `SubprocessTransport` plus read/write **pipe** transports
(`connect_read_pipe`/`connect_write_pipe`, also missing) and child-watcher /
SIGCHLD handling. Depends on §1.4-style transports and §2.1 signals.

### 2.3 UDP: `create_datagram_endpoint` + `sock_sendto` / `sock_recvfrom` — **M**
Missing. `DatagramTransport`/`DatagramProtocol`. **Completion-backend note:**
zio.ev has `NetSendTo`/`NetRecvFrom`/`NetRecvMsg` completions, so the datagram
sock ops are straightforward; the transport wrapper is the work.

### 2.4 `shutdown_asyncgens` (real, not a stub) — **M**
Currently a **no-op stub**, so `async def` generators aren't guaranteed to be
`aclose`d at shutdown (silent resource leaks). Needs `sys.set_asyncgen_hooks`
in `run_forever` + tracking (tracked as task #10).

### 2.5 `add_reader` / `add_writer` / `remove_reader` / `remove_writer` — **M, awkward**
Missing. The **readiness** API. Used directly by some libraries (e.g. certain
DB drivers, `loop.add_reader(fd, ...)`), and by `asyncio.open_connection` on
some paths. **Completion-backend note:** this is the one place where io_uring
fights the API — there's no natural "notify me when readable." Implement with a
persistent `POLL_ADD` (poll) completion per fd that re-arms and invokes the
callback. Doable but it's the least-natural fit. Not needed by transports
(§1.4), only by code that calls it directly.

## Tier 3 — correctness gaps in what already exists

### 3.1 `close()` doesn't drain in-flight ops — **S, real leak**
An op still outstanding at `loop.close()` (e.g. a background task's `recv`)
leaks its op struct, buffer, and future ref; `closeRuntime` tears down the ev
loop without reaping pending completions. zio's own model reaps every
completion. Fix: cancel + drive the loop until inflight ops complete on close.

### 3.2 `sock_connect` — numeric + synchronous DNS only — **S**
Hostnames are resolved with a blocking `socket.getaddrinfo` on the loop thread.
Folds into §1.3.

### 3.3 Accept backlog not drained (connection ramp) — **S–M**
The accept path takes one connection per loop iteration, so a burst of N
connections ramps up slowly (visible as inflated p99 in short benchmarks; task
#11). Fix: drain the backlog per readiness, or io_uring **multishot accept**.

### 3.4 Debug mode is a no-op — **M**
`get_debug()` is always `False` and `set_debug()` does nothing; no
slow-callback warnings, no coroutine-origin tracking, no source tracebacks on
handles. `PYTHONASYNCIODEBUG` / `asyncio.run(debug=True)` silently does nothing.

## Tier 4 — completeness (low priority)

- `sock_recv_into`, `sock_sendfile`, `sendfile` (zero-copy), `sock_sendto` /
  `sock_recvfrom` / `sock_recvfrom_into`
- `create_unix_connection` / `create_unix_server` (AF_UNIX)
- `connect_accepted_socket`
- `connect_read_pipe` / `connect_write_pipe` (needed by §2.2)
- `getnameinfo`

## Suggested order

1. **§0.1 GIL release around the poll** — unblocks all threaded features.
2. **§1.1 `call_soon_threadsafe`** + **§1.2 `run_in_executor`** — small once §0.1
   lands; unlocks `to_thread`, executor DNS, threaded libs.
3. **§1.3 `getaddrinfo`/`getnameinfo`** + fix **§3.2 `sock_connect`**.
4. **§1.4 Transport/Protocol + `create_connection`/`create_server`** — the
   keystone; this alone brings `asyncio.start_server`/`open_connection` and most
   of the networking ecosystem (aiohttp, DB drivers) online.
5. **§3.1 close-drain**, **§2.4 asyncgens**, **§2.1 signals** — robustness for
   real services.
6. **§1.5 SSL**, **§2.2 subprocess**, **§2.3 UDP** — the remaining big surfaces.
7. Tier 3.3/3.4 and Tier 4 as needed.

The single highest-leverage item is **§1.4** (transports) — it's what turns
zioloop from "a fast loop you can hand-write sockets on" into "a loop the
asyncio ecosystem runs on." Everything in Tier 0/1 before it is the plumbing
that makes it correct and complete.
