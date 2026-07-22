"""blazio: a fast asyncio event loop backed by zio.ev (io_uring/epoll).

Usage:

    import asyncio, blazio
    asyncio.run(main(), loop_factory=blazio.new_event_loop)

The hot path (call_soon, ready-queue drain, run_forever, sock_*) is a Zig
extension over zio.ev; the asyncio-compat glue is thin Python on top.
"""

from __future__ import annotations

from . import _blazio
from ._file import open
from ._loop import EventLoop

__all__ = ["EventLoop", "new_event_loop", "open", "_blazio"]


def new_event_loop() -> EventLoop:
    return EventLoop()
