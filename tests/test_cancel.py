"""True socket-op cancellation: cancelling the awaiting task must abort the
in-flight ev op, not merely flip the future. The decisive test: a cancelled
recv must NOT consume bytes that arrive later."""

import asyncio
import contextlib
import socket

import zioloop


@contextlib.contextmanager
def socketpair():
    a, b = socket.socketpair()
    a.setblocking(False)
    b.setblocking(False)
    with a, b:
        yield a, b


def test_cancelled_recv_does_not_consume_data():
    async def main():
        loop = asyncio.get_running_loop()
        with socketpair() as (a, b):

            async def do_recv():
                return await loop.sock_recv(b, 100)

            # Start a recv on b (nothing sent yet), let it submit, cancel it.
            t = loop.create_task(do_recv())
            await asyncio.sleep(0.02)
            t.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await t

            # If the cancelled recv was truly aborted, the bytes we send now are
            # delivered to a fresh recv. If it merely flipped the future and left
            # the ev op pending, that op would swallow these bytes and this recv
            # would hang -> TimeoutError.
            await loop.sock_sendall(a, b"payload")
            return await asyncio.wait_for(loop.sock_recv(b, 100), timeout=1.0)

    loop = zioloop.EventLoop()
    try:
        assert loop.run_until_complete(main()) == b"payload"
    finally:
        loop.close()


def test_cancel_blocked_recv_delivers_cancellederror():
    # A task blocked in recv, cancelled, must receive CancelledError. With
    # deferred cancellation the ev op is reaped before the await returns, so the
    # subsequent close() (on context exit) is safe.
    events = []

    async def main():
        loop = asyncio.get_running_loop()
        with socketpair() as (_a, b):

            async def do_recv():
                try:
                    await loop.sock_recv(b, 100)
                except asyncio.CancelledError:
                    events.append("cancelled")
                    raise

            t = loop.create_task(do_recv())
            await asyncio.sleep(0.02)  # recv op submitted and pending
            t.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await t
        return "ok"

    loop = zioloop.EventLoop()
    try:
        assert loop.run_until_complete(main()) == "ok"
    finally:
        loop.close()
    assert events == ["cancelled"], events


def test_wait_for_timeout_cancels_recv():
    async def main():
        loop = asyncio.get_running_loop()
        with socketpair() as (_a, b):
            try:
                await asyncio.wait_for(loop.sock_recv(b, 100), timeout=0.05)
            except asyncio.TimeoutError:
                return "timed_out"
            return "no"

    loop = zioloop.EventLoop()
    try:
        assert loop.run_until_complete(main()) == "timed_out"
    finally:
        loop.close()


def test_sock_future_is_future_subclass():
    # The native _sock_recv returns our SockFuture; verify it is an
    # asyncio.Future and completes normally (fed data, no cancel/close races).
    async def main():
        loop = asyncio.get_running_loop()
        with socketpair() as (a, b):
            fut = loop._sock_recv(b.fileno(), 10)
            assert isinstance(fut, asyncio.Future), type(fut)
            await loop.sock_sendall(a, b"hi")
            assert (await fut) == b"hi"
        return "ok"

    loop = zioloop.EventLoop()
    try:
        assert loop.run_until_complete(main()) == "ok"
    finally:
        loop.close()


def test_unawaited_sock_recv_submits_no_op():
    # sock_recv is a coroutine: an un-awaited one must not submit any io_uring
    # op, so closing the socket afterward is safe (no submit-after-close/EBADF).
    async def main():
        loop = asyncio.get_running_loop()
        with socketpair() as (_a, b):
            coro = loop.sock_recv(b, 10)  # never awaited
            coro.close()  # discard without running it
        return "ok"

    loop = zioloop.EventLoop()
    try:
        assert loop.run_until_complete(main()) == "ok"
    finally:
        loop.close()


if __name__ == "__main__":
    test_sock_future_is_future_subclass()
    print("SockFuture is asyncio.Future subclass: ok")
    test_unawaited_sock_recv_submits_no_op()
    print("un-awaited sock_recv submits no op: ok")
    test_cancel_blocked_recv_delivers_cancellederror()
    print("cancel blocked recv delivers CancelledError: ok")
    test_wait_for_timeout_cancels_recv()
    print("wait_for timeout cancels recv: ok")
    test_cancelled_recv_does_not_consume_data()
    print("cancelled recv does not consume data: ok")
    print("ALL PASSED")
