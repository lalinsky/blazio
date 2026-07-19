"""Python-side asyncio glue on top of the native ``_zioloop.Loop``.

The hot path (call_soon, the ready-queue drain, run_forever) lives in the Zig
extension. The methods here are called at most once per run or per task, so
Python is fine for them. We reuse asyncio's own Future/Task/ensure_future,
which drive themselves entirely through the native ``call_soon``.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import functools
import os
import socket
import sys
import traceback

from ._zioloop import Loop as _Loop
from ._ssl import default_client_context, make_ssl_transport
from ._transport import _Server, _new_transport


def _signal_noop(signum, frame):
    # CPython runs this so the signal's wakeup byte is written; the reader loop
    # does the real dispatch.
    pass


def _fileno(fd):
    return fd if isinstance(fd, int) else fd.fileno()


def _bind(callback, args):
    return callback if not args else functools.partial(callback, *args)


class EventLoop(_Loop, asyncio.AbstractEventLoop):
    def __init__(self):
        super().__init__()
        self._exception_handler = None
        self._task_factory = None
        self._default_executor = None
        self._signal_handlers = {}  # signum -> (callback, args)
        self._signal_ssock = None   # read end; a persistent sock_recv drains it
        self._signal_csock = None   # write end; set_wakeup_fd target
        self._signal_reader = None  # the reader task

    # -- executor / threads ------------------------------------------------
    # Works because run_forever releases the GIL around the blocking poll, so
    # executor threads can run, and their result is marshaled back via the
    # native call_soon_threadsafe (which wakes the loop).

    def run_in_executor(self, executor, func, *args):
        if executor is None:
            if self._default_executor is None:
                self._default_executor = concurrent.futures.ThreadPoolExecutor()
            executor = self._default_executor
        cf = executor.submit(func, *args)
        return asyncio.futures.wrap_future(cf, loop=self)

    def set_default_executor(self, executor):
        self._default_executor = executor

    # -- name resolution ---------------------------------------------------
    # Run the blocking resolver in the executor, like stock asyncio.

    async def getaddrinfo(self, host, port, *, family=0, type=0, proto=0, flags=0):
        return await self.run_in_executor(
            None, socket.getaddrinfo, host, port, family, type, proto, flags
        )

    async def getnameinfo(self, sockaddr, flags=0):
        return await self.run_in_executor(None, socket.getnameinfo, sockaddr, flags)

    # -- signals -----------------------------------------------------------
    # Unix only (asyncio raises NotImplementedError on Windows). We go through
    # CPython's signal module rather than installing our own sigaction, so
    # signal.signal/KeyboardInterrupt keep working: signal.set_wakeup_fd points
    # at one end of a socketpair, CPython writes the signal number as a byte on
    # every signal, and a persistent sock_recv on the other end both wakes the
    # loop and delivers the signum to dispatch.

    def add_signal_handler(self, sig, callback, *args):
        import signal
        import threading
        if sys.platform == "win32":
            raise NotImplementedError("add_signal_handler() is not supported on Windows")
        if threading.current_thread() is not threading.main_thread():
            raise RuntimeError("add_signal_handler() must be called from the main thread")
        if not isinstance(sig, int):
            raise TypeError(f"sig must be an int, not {sig!r}")
        if sig not in signal.valid_signals():
            raise ValueError(f"invalid signal number {sig}")
        self._setup_signal_wakeup()
        self._signal_handlers[sig] = (callback, args)
        try:
            # A no-op Python handler keeps CPython's machinery running for this
            # signal (so the wakeup byte is written); dispatch happens in the reader.
            signal.signal(sig, _signal_noop)
            signal.siginterrupt(sig, False)
        except (OSError, RuntimeError, ValueError) as exc:
            del self._signal_handlers[sig]
            if not self._signal_handlers:
                self._teardown_signal_wakeup()
            if isinstance(exc, RuntimeError):
                raise
            raise RuntimeError(str(exc)) from None

    def remove_signal_handler(self, sig):
        import signal
        if sig not in self._signal_handlers:
            return False
        del self._signal_handlers[sig]
        handler = signal.default_int_handler if sig == signal.SIGINT else signal.SIG_DFL
        try:
            signal.signal(sig, handler)
        except OSError:
            pass
        if not self._signal_handlers:
            self._teardown_signal_wakeup()
        return True

    def _setup_signal_wakeup(self):
        if self._signal_ssock is not None:
            return
        import signal
        self._signal_ssock, self._signal_csock = socket.socketpair()
        self._signal_ssock.setblocking(False)
        self._signal_csock.setblocking(False)
        # warn_on_full_buffer=False: a burst just coalesces, we don't want noise.
        signal.set_wakeup_fd(self._signal_csock.fileno(), warn_on_full_buffer=False)
        self._signal_reader = self.create_task(self._signal_reader_loop())

    async def _signal_reader_loop(self):
        try:
            while True:
                data = await self.sock_recv(self._signal_ssock, 4096)
                if not data:
                    return
                for signum in data:  # each byte is a signal number
                    handler = self._signal_handlers.get(signum)
                    if handler is not None:
                        callback, args = handler
                        self.call_soon(callback, *args)
        except asyncio.CancelledError:
            pass

    def _teardown_signal_wakeup(self):
        import signal
        try:
            signal.set_wakeup_fd(-1)
        except (ValueError, OSError):
            pass
        if self._signal_reader is not None:
            self._signal_reader.cancel()
            self._signal_reader = None
        if self._signal_ssock is not None:
            self._signal_ssock.close()
            self._signal_csock.close()
            self._signal_ssock = self._signal_csock = None

    def close(self):
        for sig in list(self._signal_handlers):
            self.remove_signal_handler(sig)
        super().close()

    # -- transports: create_connection / create_server ---------------------
    # Built on the completion sock_* ops (not add_reader), like uvloop.

    async def create_connection(self, protocol_factory, host=None, port=None, *,
                                ssl=None, family=0, proto=0, flags=0, sock=None,
                                local_addr=None, server_hostname=None, **_ignored):
        if ssl:
            import ssl as _sslmod
            sslcontext = ssl if isinstance(ssl, _sslmod.SSLContext) else default_client_context()
            if server_hostname is None:
                if host is None:
                    raise ValueError("server_hostname is required for ssl without a host")
                server_hostname = host
        else:
            sslcontext = None
        if sock is None:
            if host is None or port is None:
                raise ValueError("host and port required when sock is None")
            infos = await self.getaddrinfo(
                host, port, family=family, type=socket.SOCK_STREAM, proto=proto, flags=flags
            )
            if not infos:
                raise OSError("getaddrinfo() returned empty list")
            exc = None
            for fam, typ, pro, _canon, addr in infos:
                sock = None
                try:
                    sock = socket.socket(fam, typ, pro)
                    sock.setblocking(False)
                    if local_addr is not None:
                        sock.bind(local_addr)
                    await self.sock_connect(sock, addr)
                    break
                except OSError as e:
                    if sock is not None:
                        sock.close()
                    sock = None
                    exc = e
            if sock is None:
                raise exc
        else:
            sock.setblocking(False)

        protocol = protocol_factory()
        waiter = self.create_future()
        if sslcontext is not None:
            transport = make_ssl_transport(
                self, sock, protocol, sslcontext, waiter,
                server_side=False, server_hostname=server_hostname,
            )
        else:
            transport = _new_transport(self, sock, protocol, waiter=waiter)
        try:
            await waiter
        except BaseException:
            transport.close()
            raise
        return transport, protocol

    async def create_server(self, protocol_factory, host=None, port=None, *,
                            family=socket.AF_UNSPEC, flags=socket.AI_PASSIVE, sock=None,
                            backlog=100, ssl=None, reuse_address=None, reuse_port=None,
                            start_serving=True, **_ignored):
        if ssl:
            import ssl as _sslmod
            if not isinstance(ssl, _sslmod.SSLContext):
                raise TypeError("ssl= must be an SSLContext for a server")
        if sock is not None:
            sockets = [sock]
        else:
            if reuse_address is None:
                reuse_address = os.name == "posix" and sys.platform != "cygwin"
            infos = await self.getaddrinfo(
                host, port, family=family, type=socket.SOCK_STREAM, flags=flags
            )
            if not infos:
                raise OSError("getaddrinfo() returned empty list")
            sockets = []
            try:
                for fam, typ, pro, _canon, addr in infos:
                    s = socket.socket(fam, typ, pro)
                    if reuse_address:
                        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                    if reuse_port:
                        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
                    s.bind(addr)
                    sockets.append(s)
            except OSError:
                for s in sockets:
                    s.close()
                raise

        server = _Server(self, sockets, protocol_factory, backlog, ssl or None)
        if start_serving:
            server._start_serving()
        return server

    # -- factories ---------------------------------------------------------

    def create_future(self):
        return asyncio.Future(loop=self)

    def create_task(self, coro, *, name=None, context=None):
        if self._task_factory is not None:
            task = self._task_factory(self, coro)
        else:
            try:
                task = asyncio.Task(coro, loop=self, name=name, context=context)
            except TypeError:
                # Older signature without context.
                task = asyncio.Task(coro, loop=self, name=name)
        return task

    def set_task_factory(self, factory):
        self._task_factory = factory

    def get_task_factory(self):
        return self._task_factory

    # -- running -----------------------------------------------------------

    def run_forever(self):
        # asyncio helpers (gather, ensure_future, get_running_loop) rely on the
        # running-loop TLS that stock BaseEventLoop.run_forever sets. The hot
        # loop itself is native; we just bracket it here.
        asyncio.events._set_running_loop(self)
        try:
            super().run_forever()
        finally:
            asyncio.events._set_running_loop(None)

    # -- run_until_complete ------------------------------------------------

    def run_until_complete(self, future):
        fut = asyncio.ensure_future(future, loop=self)
        fut.add_done_callback(_stop_on_done)
        try:
            self.run_forever()
        finally:
            fut.remove_done_callback(_stop_on_done)
        if not fut.done():
            raise RuntimeError("Event loop stopped before Future completed.")
        return fut.result()

    # -- sockets -----------------------------------------------------------
    # The native _sock_* methods issue ev Net completions and return Futures.
    # Sockets must be non-blocking (asyncio's contract). recv/sendall return
    # the native Future directly; connect/accept need a little Python glue.

    # These are coroutines (not future-returning) on purpose. With a completion
    # backend the io_uring op pins the fd only once its SQE is submitted; a bare
    # future would hand the app an op whose SQE is still unsubmitted, so the app
    # could close the fd before the loop flushes it, and the op would then be
    # submitted on a closed (or reused!) fd. Being a coroutine means no op exists
    # until it's awaited, and awaiting suspends the task so the loop flushes the
    # SQE (pinning the fd) before the app can regain control. Matches asyncio.

    async def sock_recv(self, sock, nbytes):
        return await self._sock_recv(sock.fileno(), nbytes)

    async def sock_sendall(self, sock, data):
        return await self._sock_sendall(sock.fileno(), data)

    async def sock_connect(self, sock, address):
        host, port = address[0], address[1]
        try:
            fut = self._sock_connect(sock.fileno(), host, int(port))
        except ValueError:
            # Resolve a hostname to a numeric address first (synchronous for
            # now; a future milestone routes this through ev's async DNS).
            infos = socket.getaddrinfo(host, port, sock.family, sock.type, sock.proto)
            _, _, _, _, sockaddr = infos[0]
            fut = self._sock_connect(sock.fileno(), sockaddr[0], int(sockaddr[1]))
        return await fut

    async def sock_accept(self, sock):
        fd = await self._sock_accept(sock.fileno())
        conn = socket.socket(sock.family, sock.type, sock.proto, fileno=fd)
        conn.setblocking(False)
        try:
            peer = conn.getpeername()
        except OSError:
            peer = None
        return conn, peer

    # -- readiness (add_reader / add_writer) -------------------------------
    # Each is a persistent native NetPoll watcher: it fires the callback on
    # readiness and re-arms, giving level-triggered semantics. The Python layer
    # just binds *args and picks the direction (0 = read, 1 = write).

    def add_reader(self, fd, callback, *args):
        self._add_poller(_fileno(fd), 0, _bind(callback, args))

    def remove_reader(self, fd):
        return self._remove_poller(_fileno(fd), 0)

    def add_writer(self, fd, callback, *args):
        self._add_poller(_fileno(fd), 1, _bind(callback, args))

    def remove_writer(self, fd):
        return self._remove_poller(_fileno(fd), 1)

    async def sock_sendfile(self, sock, file, offset=0, count=None, *, fallback=True):
        self._check_sendfile_params(sock, file, offset, count)
        # zio's NetSendFile reads from the fd at `offset` (it doesn't move the
        # file position); count is None -> to EOF, encoded as -1 natively.
        return await self._sock_sendfile(
            sock.fileno(), file.fileno(), offset, -1 if count is None else count
        )

    @staticmethod
    def _check_sendfile_params(sock, file, offset, count):
        if "b" not in getattr(file, "mode", "b"):
            raise ValueError("file should be opened in binary mode")
        if sock.type != socket.SOCK_STREAM:
            raise ValueError("only SOCK_STREAM type sockets are supported")
        if count is not None:
            if not isinstance(count, int):
                raise TypeError(f"count must be a positive integer (got {count!r})")
            if count <= 0:
                raise ValueError(f"count must be a positive integer (got {count!r})")
        if offset < 0:
            raise ValueError(f"offset must be a non-negative integer (got {offset!r})")

    # -- shutdown hooks (asyncio.run teardown) ----------------------------

    async def shutdown_asyncgens(self):
        # We don't track async generators yet; nothing to finalize.
        return

    async def shutdown_default_executor(self, *args):  # *args: ignore the 3.12 timeout arg
        ex = self._default_executor
        self._default_executor = None
        if ex is not None:
            ex.shutdown(wait=False)

    def set_debug(self, enabled):
        # Debug mode is a no-op for now (get_debug() is always False).
        pass

    # -- exception handling -----------------------------------------------

    def set_exception_handler(self, handler):
        self._exception_handler = handler

    def get_exception_handler(self):
        return self._exception_handler

    def default_exception_handler(self, context):
        message = context.get("message") or "Unhandled exception in event loop"
        print(message, file=sys.stderr)
        exc = context.get("exception")
        if exc is not None:
            traceback.print_exception(type(exc), exc, exc.__traceback__)
        for key, value in context.items():
            if key in ("message", "exception"):
                continue
            print(f"{key}: {value!r}", file=sys.stderr)

    def call_exception_handler(self, context):
        handler = self._exception_handler
        if handler is None:
            self.default_exception_handler(context)
            return
        try:
            handler(self, context)
        except (SystemExit, KeyboardInterrupt):
            raise
        except BaseException:
            self.default_exception_handler(
                {"message": "Unhandled error in exception handler", "context": context}
            )


def _stop_on_done(fut):
    fut.get_loop().stop()
