"""Unix signal handling via signal.set_wakeup_fd + a persistent sock_recv reader.

The reader both wakes the loop (the wakeup byte lands on the pipe the loop is
polling) and delivers the signal number to dispatch. asyncio only supports this
on Unix, so these are skipped on Windows.
"""

import asyncio
import os
import signal
import sys
import threading
import time

import pytest

import zioloop

pytestmark = pytest.mark.skipif(
    sys.platform == "win32", reason="signal handlers are Unix-only (as in stdlib asyncio)"
)


def test_signal_dispatch_and_wakeup():
    """A signal delivered while the loop is blocked in the poll wakes it and runs
    the registered handler."""
    async def main():
        loop = asyncio.get_running_loop()
        got = []
        ev = asyncio.Event()

        def handler():
            got.append(signal.SIGUSR1)
            ev.set()

        loop.add_signal_handler(signal.SIGUSR1, handler)

        def sender():
            time.sleep(0.1)  # ensure the loop is parked in the poll
            os.kill(os.getpid(), signal.SIGUSR1)
        threading.Thread(target=sender, daemon=True).start()

        await asyncio.wait_for(ev.wait(), timeout=5)
        assert loop.remove_signal_handler(signal.SIGUSR1) is True
        return got

    loop = zioloop.new_event_loop()
    try:
        got = loop.run_until_complete(main())
    finally:
        loop.close()
    assert got == [signal.SIGUSR1]


def test_signal_handler_args():
    async def main():
        loop = asyncio.get_running_loop()
        ev = asyncio.Event()
        seen = []
        loop.add_signal_handler(signal.SIGUSR2, lambda *a: (seen.extend(a), ev.set()), "x", 1)
        os.kill(os.getpid(), signal.SIGUSR2)
        await asyncio.wait_for(ev.wait(), timeout=5)
        loop.remove_signal_handler(signal.SIGUSR2)
        return seen

    loop = zioloop.new_event_loop()
    try:
        seen = loop.run_until_complete(main())
    finally:
        loop.close()
    assert seen == ["x", 1]


def test_remove_returns_false_when_absent():
    loop = zioloop.new_event_loop()
    try:
        assert loop.remove_signal_handler(signal.SIGUSR1) is False
    finally:
        loop.close()


def test_add_signal_handler_requires_main_thread():
    loop = zioloop.new_event_loop()
    err = []

    def worker():
        try:
            loop.add_signal_handler(signal.SIGUSR1, lambda: None)
        except Exception as e:  # noqa: BLE001
            err.append(e)

    t = threading.Thread(target=worker)
    t.start()
    t.join()
    loop.close()
    assert err and isinstance(err[0], RuntimeError)


def test_invalid_signal_rejected():
    loop = zioloop.new_event_loop()
    try:
        with pytest.raises(ValueError):
            loop.add_signal_handler(999999, lambda: None)
    finally:
        loop.close()
