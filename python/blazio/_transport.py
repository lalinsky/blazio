"""Wiring for the native (Zig) Transport plus the Server object.

The transport itself (`_blazio.Transport`) lives in the extension: it drives a
read loop with ev NetRecv completions (delivering protocol.data_received
straight from the completion, no per-read coroutine) and a write loop with
NetSend + a synchronous-send fast path. Here we just build the extra-info dict
and schedule connection_made / start-reading, and provide the Server.
"""

from __future__ import annotations

import asyncio
import errno
import socket


def _safe(fn):
    try:
        return fn()
    except OSError:
        return None


def _set_nodelay(sock):
    # Disable Nagle on TCP sockets, like uvloop does. Without this a server that
    # writes headers and body as separate sends stalls ~40ms on the peer's
    # delayed ACK (e.g. uvicorn's two-write response path). We match uvloop and
    # set it on any AF_INET/AF_INET6 stream socket -- we deliberately do NOT
    # gate on sock.proto == IPPROTO_TCP, because accepted sockets report
    # proto == 0, which is exactly why plain asyncio fails to set nodelay here.
    if (sock.family in (socket.AF_INET, socket.AF_INET6)
            and sock.type == socket.SOCK_STREAM):
        try:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass


def _new_transport(loop, sock, protocol, waiter=None, server=None):
    _set_nodelay(sock)
    extra = {
        "socket": sock,
        "sockname": _safe(sock.getsockname),
        "peername": _safe(sock.getpeername),
    }
    transport = loop._make_transport(sock, protocol, extra, server)
    # One scheduling hop instead of three: connection_made, start-reading and
    # the connect waiter all run in a single callback. uvloop does this setup
    # natively (in Cython); batching the call_soon here removes two Handle
    # allocations + dispatches per connection, which shows up under churn.
    loop.call_soon(_start_transport, protocol, transport, waiter)
    return transport


def _start_transport(protocol, transport, waiter):
    try:
        protocol.connection_made(transport)
        transport._start_reading()
    except BaseException as exc:
        if waiter is not None and not waiter.cancelled():
            waiter.set_exception(exc)
        transport.close()
        return
    if waiter is not None and not waiter.cancelled():
        waiter.set_result(None)


class _Server(asyncio.AbstractServer):
    def __init__(self, loop, sockets, protocol_factory, backlog, sslcontext=None):
        self._loop = loop
        self._sockets = sockets
        self._protocol_factory = protocol_factory
        self._backlog = backlog
        self._sslcontext = sslcontext
        self._accept_tasks = []
        self._active_count = 0  # live connections
        self._waiters = []
        self._serving = False
        self._serve_forever_fut = None

    def _attach(self):
        self._active_count += 1

    def _detach(self):
        self._active_count -= 1
        if self._active_count == 0 and self._sockets is None:
            self._wakeup()

    def _start_serving(self):
        if self._serving:
            return
        self._serving = True
        for sock in self._sockets:
            sock.listen(self._backlog)
            sock.setblocking(False)
            task = self._loop.create_task(self._accept_loop(sock))
            # The accept task owns the socket: its sock_accept stays armed until
            # zio reaps the completion, so closing the fd in close() would pull it
            # out from under an in-flight op (and free the number for reuse while
            # zio still has it registered). Close from the done callback rather
            # than a finally inside the coroutine -- a task cancelled before its
            # first step never runs its body at all, so a finally would not fire.
            task.add_done_callback(lambda _t, s=sock: s.close())
            self._accept_tasks.append(task)

    async def _accept_loop(self, sock):
        while True:
            try:
                conn, _addr = await self._loop.sock_accept(sock)
            except asyncio.CancelledError:
                return
            except OSError as exc:
                if not self._accept_error_ok(sock, exc):
                    return  # fatal (e.g. EBADF from close())
                continue
            self._handle_conn(conn)
            # Drain the rest of the backlog without going back to the loop, so a
            # burst of connections is accepted in one iteration (better p99 at
            # connection-establishment time).
            while True:
                try:
                    conn, _addr = sock.accept()
                except (BlockingIOError, InterruptedError):
                    break
                except OSError as exc:
                    self._accept_error_ok(sock, exc)  # log if transient
                    break
                self._handle_conn(conn)

    def _accept_error_ok(self, sock, exc):
        """True if the accept error is transient (log + keep serving)."""
        if exc.errno in (errno.EMFILE, errno.ENFILE, errno.ENOBUFS,
                         errno.ENOMEM, errno.ECONNABORTED):
            if exc.errno != errno.ECONNABORTED:
                self._loop.call_exception_handler({
                    "message": "socket.accept() out of system resource",
                    "exception": exc,
                    "socket": sock,
                })
            return True
        return False

    def _handle_conn(self, conn):
        conn.setblocking(False)
        protocol = self._protocol_factory()
        self._attach()
        try:
            if self._sslcontext is not None:
                from ._ssl import make_ssl_transport  # lazy: avoids import cycle
                make_ssl_transport(self._loop, conn, protocol, self._sslcontext,
                                   None, server_side=True, server=self)
            else:
                _new_transport(self._loop, conn, protocol, server=self)
        except BaseException:
            self._detach()  # don't strand _active_count / wait_closed()
            conn.close()
            raise

    def get_loop(self):
        return self._loop

    def is_serving(self):
        return self._serving

    @property
    def sockets(self):
        return tuple(self._sockets) if self._sockets is not None else ()

    async def start_serving(self):
        self._start_serving()

    def close(self):
        sockets = self._sockets
        if sockets is None:
            return
        self._sockets = None
        started = self._serving
        self._serving = False
        for task in self._accept_tasks:
            task.cancel()  # kept for wait_closed(); each closes its own socket
        if not started:
            # No accept task was ever created to own these, so close them here;
            # otherwise each task's done callback does it once its op is reaped.
            for sock in sockets:
                sock.close()
        if self._serve_forever_fut is not None and not self._serve_forever_fut.done():
            self._serve_forever_fut.cancel()
        if self._active_count == 0:
            self._wakeup()

    def _wakeup(self):
        for w in self._waiters:
            if not w.done():
                w.set_result(None)
        self._waiters = []

    async def wait_closed(self):
        if self._sockets is not None or self._active_count > 0:
            waiter = self._loop.create_future()
            self._waiters.append(waiter)
            await waiter
        # An accept task closes its listening socket only after its sock_accept
        # has been reaped, so join them here: a resolved wait_closed() then means
        # the fds are really gone, not just that we asked for them to go.
        tasks, self._accept_tasks = self._accept_tasks, []
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def serve_forever(self):
        if self._serve_forever_fut is not None:
            raise RuntimeError("server is already being awaited on serve_forever()")
        self._start_serving()
        self._serve_forever_fut = self._loop.create_future()
        try:
            await self._serve_forever_fut
        except asyncio.CancelledError:
            try:
                self.close()
                await self.wait_closed()
            finally:
                raise
        finally:
            self._serve_forever_fut = None

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        self.close()
        await self.wait_closed()
