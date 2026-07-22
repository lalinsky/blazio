"""Python-side asyncio glue on top of the native ``_blazio.Loop``.

The hot path (call_soon, the ready-queue drain, run_forever) lives in the Zig
extension. The methods here are called at most once per run or per task, so
Python is fine for them. We reuse asyncio's own Future/Task/ensure_future,
which drive themselves entirely through the native ``call_soon``.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import contextvars
import functools
import os
import socket
import subprocess
import sys
import traceback
import weakref

from ._blazio import Loop as _Loop
from ._ssl import default_client_context, make_ssl_transport
from ._transport import _Server, _new_transport


def _signal_noop(signum, frame):
    # CPython runs this so the signal's wakeup byte is written; the reader loop
    # does the real dispatch.
    pass


def _fileno(fd):
    return fd if isinstance(fd, int) else fd.fileno()


def _numeric_getaddrinfo(host, port, family, type, proto, flags):
    """Synthesize a getaddrinfo result when host is an IP literal, else None.

    Conservative: only when a concrete socket type and default flags are given
    (all internal callers do), so we never diverge from libc for the cases that
    need real resolution (service names, AI_CANONNAME, host=None, ...).
    """
    if flags or type == 0:
        return None
    if isinstance(host, bytes):
        try:
            host = host.decode("ascii")
        except UnicodeDecodeError:
            return None
    if not isinstance(host, str) or not host:
        return None
    try:
        port_num = int(port) if port is not None else 0
    except (TypeError, ValueError):
        return None  # service name -> needs resolution
    fams = (socket.AF_INET, socket.AF_INET6) if family in (0, socket.AF_UNSPEC) else (family,)
    for fam in fams:
        try:
            socket.inet_pton(fam, host)
        except OSError:
            continue
        sockaddr = (host, port_num) if fam == socket.AF_INET else (host, port_num, 0, 0)
        return [(fam, type, proto, "", sockaddr)]
    return None


class _NullSelector:
    # We reuse the stdlib's _SelectorDatagramTransport, whose __repr__ probes
    # loop._selector to show read/write state. We don't have a selector, so
    # report "nothing registered".
    def get_key(self, fd):
        raise KeyError(fd)


def _bind(callback, args, context):
    cb = callback if not args else functools.partial(callback, *args)
    # Readiness callbacks run in the context captured when they were registered,
    # as asyncio's own Handle does. Re-running one Context sequentially is fine;
    # only re-entering it would not be.
    return cb if context is None else functools.partial(context.run, cb)


class EventLoop(_Loop, asyncio.AbstractEventLoop):
    def __init__(self):
        super().__init__()
        self._exception_handler = None
        self._task_factory = None
        self._default_executor = None
        self._signal_handlers = {}  # signum -> (callback, args)
        self._transports = {}       # fd -> transport, for reused _SelectorTransport
        self._selector = _NullSelector()  # _SelectorDatagramTransport.__repr__ probes it
        self._asyncgens = weakref.WeakSet()
        self._asyncgens_shutdown_called = False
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
        # Fast path: an IP literal needs no resolution -- skip the thread hop
        # (the common case for dialing a known address).
        numeric = _numeric_getaddrinfo(host, port, family, type, proto, flags)
        if numeric is not None:
            return numeric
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
        reader, self._signal_reader = self._signal_reader, None
        ssock, csock = self._signal_ssock, self._signal_csock
        self._signal_ssock = self._signal_csock = None
        if ssock is None:
            return
        csock.close()  # write end: only ever set_wakeup_fd's target, no loop op
        if reader is not None and not reader.done() and self.is_running():
            # The reader's sock_recv is still armed, and cancellation is only
            # delivered once zio reaps that completion, so let the task close the
            # read end on its way out rather than pulling the fd out from under it.
            reader.add_done_callback(lambda _t: ssock.close())
            reader.cancel()
        else:
            if reader is not None:
                reader.cancel()
            ssock.close()

    def close(self):
        for sig in list(self._signal_handlers):
            self.remove_signal_handler(sig)
        executor = self._default_executor
        if executor is not None:
            self._default_executor = None
            executor.shutdown(wait=False)  # don't leak the pool on a bare close()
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
                        if not hasattr(socket, "SO_REUSEPORT"):
                            raise ValueError("reuse_port not supported by socket module")
                        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
                    # Disable dualstack so binding both '::' and '0.0.0.0' (what
                    # AI_PASSIVE returns for host=None) doesn't collide on EADDRINUSE.
                    if fam == socket.AF_INET6 and hasattr(socket, "IPPROTO_IPV6"):
                        s.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 1)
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
        # loop itself is native; we just bracket it here. We also install the
        # async-generator hooks so shutdown_asyncgens() can finalize them.
        if asyncio.events._get_running_loop() is not None:
            raise RuntimeError(
                "Cannot run the event loop while another loop is running")
        old_agen_hooks = sys.get_asyncgen_hooks()
        sys.set_asyncgen_hooks(firstiter=self._asyncgen_firstiter_hook,
                               finalizer=self._asyncgen_finalizer_hook)
        asyncio.events._set_running_loop(self)
        try:
            super().run_forever()
        finally:
            asyncio.events._set_running_loop(None)
            sys.set_asyncgen_hooks(*old_agen_hooks)

    def _asyncgen_firstiter_hook(self, agen):
        if self._asyncgens_shutdown_called:
            import warnings
            warnings.warn(
                f"asynchronous generator {agen!r} was scheduled after "
                f"loop.shutdown_asyncgens() call",
                ResourceWarning, source=self)
        self._asyncgens.add(agen)

    def _asyncgen_finalizer_hook(self, agen):
        self._asyncgens.discard(agen)
        if not self.is_closed():
            self.call_soon_threadsafe(self.create_task, agen.aclose())

    # -- run_until_complete ------------------------------------------------

    def run_until_complete(self, future):
        new_task = not asyncio.isfuture(future)
        fut = asyncio.ensure_future(future, loop=self)
        if new_task:
            # A wrapper task we own: don't warn if it's dropped when we stop early.
            fut._log_destroy_pending = False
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
            # The native connect takes a numeric address; resolve a hostname
            # first. This path is rarely hit -- callers usually pass an address
            # already resolved by getaddrinfo().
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

    # Private variants (int fd, no coercion) used by the pipe and datagram
    # transports, which pass the context they captured (3.15+).
    def _add_reader(self, fd, callback, *args, context=None):
        self._add_poller(fd, 0, _bind(callback, args, context))

    def _remove_reader(self, fd):
        return self._remove_poller(fd, 0)

    def _add_writer(self, fd, callback, *args, context=None):
        self._add_poller(fd, 1, _bind(callback, args, context))

    def _remove_writer(self, fd):
        return self._remove_poller(fd, 1)

    def add_reader(self, fd, callback, *args):
        if sys.platform == "win32":
            raise NotImplementedError("add_reader is not supported on Windows")
        self._add_reader(_fileno(fd), callback, *args,
                         context=contextvars.copy_context())

    def remove_reader(self, fd):
        return self._remove_reader(_fileno(fd))

    def add_writer(self, fd, callback, *args):
        if sys.platform == "win32":
            raise NotImplementedError("add_writer is not supported on Windows")
        self._add_writer(_fileno(fd), callback, *args,
                         context=contextvars.copy_context())

    def remove_writer(self, fd):
        return self._remove_writer(_fileno(fd))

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

    # -- pipes and subprocesses --------------------------------------------
    # Pipe transports are stdlib asyncio's Unix ones, which run entirely on
    # add_reader/add_writer (above). Child reaping uses the native ProcessWait
    # (io_uring waitid) instead of a SIGCHLD child watcher.

    def _make_read_pipe_transport(self, pipe, protocol, waiter=None, extra=None):
        from asyncio.unix_events import _UnixReadPipeTransport
        return _UnixReadPipeTransport(self, pipe, protocol, waiter, extra)

    def _make_write_pipe_transport(self, pipe, protocol, waiter=None, extra=None):
        from asyncio.unix_events import _UnixWritePipeTransport
        return _UnixWritePipeTransport(self, pipe, protocol, waiter, extra)

    async def connect_read_pipe(self, protocol_factory, pipe):
        protocol = protocol_factory()
        waiter = self.create_future()
        transport = self._make_read_pipe_transport(pipe, protocol, waiter)
        try:
            await waiter
        except BaseException:
            transport.close()
            raise
        return transport, protocol

    async def connect_write_pipe(self, protocol_factory, pipe):
        protocol = protocol_factory()
        waiter = self.create_future()
        transport = self._make_write_pipe_transport(pipe, protocol, waiter)
        try:
            await waiter
        except BaseException:
            transport.close()
            raise
        return transport, protocol

    async def subprocess_shell(self, protocol_factory, cmd, *,
                               stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE, universal_newlines=False,
                               shell=True, bufsize=0, encoding=None, errors=None,
                               text=None, **kwargs):
        if not isinstance(cmd, (bytes, str)):
            raise ValueError("cmd must be a string")
        if universal_newlines or text or encoding is not None or errors is not None:
            raise ValueError("text mode is not supported")
        if not shell:
            raise ValueError("shell must be True")
        if bufsize != 0:
            raise ValueError("bufsize must be 0")
        protocol = protocol_factory()
        transport = await self._make_subprocess_transport(
            protocol, cmd, True, stdin, stdout, stderr, bufsize, **kwargs)
        return transport, protocol

    async def subprocess_exec(self, protocol_factory, program, *args,
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE, universal_newlines=False,
                              shell=False, bufsize=0, encoding=None, errors=None,
                              text=None, **kwargs):
        if universal_newlines or text or encoding is not None or errors is not None:
            raise ValueError("text mode is not supported")
        if shell:
            raise ValueError("shell must be False")
        if bufsize != 0:
            raise ValueError("bufsize must be 0")
        protocol = protocol_factory()
        transport = await self._make_subprocess_transport(
            protocol, (program, *args), False, stdin, stdout, stderr, bufsize, **kwargs)
        return transport, protocol

    async def _make_subprocess_transport(self, protocol, args, shell, stdin,
                                         stdout, stderr, bufsize, extra=None, **kwargs):
        from asyncio.unix_events import _UnixSubprocessTransport
        waiter = self.create_future()
        transp = _UnixSubprocessTransport(
            self, protocol, args, shell, stdin, stdout, stderr, bufsize,
            waiter=waiter, extra=extra, **kwargs)
        # Reap the child with the native waitid completion rather than a SIGCHLD
        # child watcher; _process_exited copies the status into the Popen so it
        # never waitpid()s itself.
        self.create_task(self._reap_process(transp))
        try:
            await waiter
        except (SystemExit, KeyboardInterrupt):
            raise
        except BaseException:
            transp.close()
            await transp._wait()
            raise
        return transp

    async def _reap_process(self, transp):
        try:
            returncode = await self._wait_pid(transp.get_pid())
        except Exception:
            returncode = 255
        transp._process_exited(returncode)

    # -- datagrams (UDP) ---------------------------------------------------
    # The datagram transport is the stdlib's _SelectorDatagramTransport, which
    # runs on add_reader/add_writer + sock.recvfrom/sendto.

    def _make_datagram_transport(self, sock, protocol, address=None, waiter=None, extra=None):
        from asyncio.selector_events import _SelectorDatagramTransport
        return _SelectorDatagramTransport(self, sock, protocol, address, waiter, extra)

    async def create_datagram_endpoint(self, protocol_factory, local_addr=None,
                                       remote_addr=None, *, family=0, proto=0,
                                       flags=0, reuse_port=None,
                                       allow_broadcast=None, sock=None):
        if sys.platform == "win32":
            # The datagram transport is the stdlib selector one, which needs
            # readiness polling (add_reader); unsupported on Windows.
            raise NotImplementedError(
                "create_datagram_endpoint is not supported on Windows")
        if sock is not None:
            if sock.type == socket.SOCK_STREAM:
                raise ValueError(f"A datagram socket was expected, got {sock!r}")
            if (local_addr or remote_addr or family or proto or flags
                    or reuse_port or allow_broadcast):
                raise ValueError("socket modifier keyword arguments can not be "
                                 "used when sock is specified")
            sock.setblocking(False)
            r_addr = None
        else:
            if hasattr(socket, "AF_UNIX") and family == socket.AF_UNIX:
                raise NotImplementedError("AF_UNIX datagram endpoints are not supported")
            if not (local_addr or remote_addr):
                if family == 0:
                    raise ValueError("unexpected address family")
                addr_pairs_info = (((family, proto), (None, None)),)
            else:
                addr_infos = {}  # (family, proto) -> [local, remote]
                for idx, addr in ((0, local_addr), (1, remote_addr)):
                    if addr is not None:
                        if not (isinstance(addr, tuple) and len(addr) == 2):
                            raise TypeError("2-tuple is expected")
                        infos = await self.getaddrinfo(
                            addr[0], addr[1], family=family,
                            type=socket.SOCK_DGRAM, proto=proto, flags=flags)
                        if not infos:
                            raise OSError("getaddrinfo() returned empty list")
                        for fam, _, pro, _, address in infos:
                            addr_infos.setdefault((fam, pro), [None, None])[idx] = address
                addr_pairs_info = [
                    (key, pair) for key, pair in addr_infos.items()
                    if not ((local_addr and pair[0] is None)
                            or (remote_addr and pair[1] is None))
                ]
                if not addr_pairs_info:
                    raise ValueError("can not get address information")

            exceptions = []
            for (family, proto), (local_address, remote_address) in addr_pairs_info:
                sock = None
                r_addr = None
                try:
                    sock = socket.socket(family=family, type=socket.SOCK_DGRAM, proto=proto)
                    if reuse_port:
                        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
                    if allow_broadcast:
                        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
                    sock.setblocking(False)
                    if local_addr:
                        sock.bind(local_address)
                    if remote_addr:
                        if not allow_broadcast:
                            sock.connect(remote_address)  # UDP connect is immediate
                        r_addr = remote_address
                except OSError as exc:
                    if sock is not None:
                        sock.close()
                    exceptions.append(exc)
                except BaseException:
                    if sock is not None:
                        sock.close()
                    raise
                else:
                    break
            else:
                raise exceptions[0]

        protocol = protocol_factory()
        waiter = self.create_future()
        transport = self._make_datagram_transport(sock, protocol, r_addr, waiter)
        try:
            await waiter
        except BaseException:
            transport.close()
            raise
        return transport, protocol

    # -- shutdown hooks (asyncio.run teardown) ----------------------------

    async def shutdown_asyncgens(self):
        self._asyncgens_shutdown_called = True
        if not len(self._asyncgens):
            return
        closing_agens = list(self._asyncgens)
        self._asyncgens.clear()
        results = await asyncio.gather(
            *[ag.aclose() for ag in closing_agens], return_exceptions=True)
        for result, agen in zip(results, closing_agens):
            if isinstance(result, Exception):
                self.call_exception_handler({
                    "message": f"an error occurred during closing of "
                               f"asynchronous generator {agen!r}",
                    "exception": result,
                    "asyncgen": agen,
                })

    async def shutdown_default_executor(self, timeout=None):
        ex = self._default_executor
        self._default_executor = None
        if ex is None:
            return
        # shutdown(wait=True) blocks, so do the join on its own thread and wake
        # ourselves when it lands: asyncio.run() must not return while executor
        # threads are still live. Mirrors BaseEventLoop._do_shutdown.
        import threading
        waiter = self.create_future()

        def _join():
            try:
                ex.shutdown(wait=True)
            except BaseException as exc:
                self.call_soon_threadsafe(waiter.set_exception, exc)
            else:
                self.call_soon_threadsafe(waiter.set_result, None)

        thread = threading.Thread(target=_join)
        thread.start()
        try:
            await waiter
        finally:
            thread.join(timeout)

    def set_debug(self, enabled):
        # Debug mode is not implemented; get_debug() (from BaseEventLoop) stays False.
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
