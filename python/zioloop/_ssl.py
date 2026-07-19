"""TLS support built on the stdlib's loop-agnostic ``asyncio.sslproto``.

``SSLProtocol`` wraps any transport with an in-memory ``ssl.MemoryBIO``: it sits
as the *protocol* on our raw native transport, drives the handshake, and hands
the app an ``_SSLProtocolTransport`` that encrypts on write and decrypts on
read. It is a ``BufferedProtocol`` (get_buffer/buffer_updated), while our native
transport speaks ``data_received``, so ``_SSLBufferBridge`` copies ciphertext
between the two. The extra copy is on the ciphertext, negligible against the
crypto, and keeps the native read path unchanged.
"""

from __future__ import annotations

import ssl as _ssl
from asyncio.sslproto import SSLProtocol

from ._transport import _new_transport


def default_client_context():
    return _ssl.create_default_context()


class _SSLBufferBridge:
    """Adapt our data_received transport to a buffered SSLProtocol."""

    __slots__ = ("_ssl",)

    def __init__(self, ssl_protocol):
        self._ssl = ssl_protocol

    def connection_made(self, transport):
        self._ssl.connection_made(transport)

    def connection_lost(self, exc):
        self._ssl.connection_lost(exc)

    def pause_writing(self):
        self._ssl.pause_writing()

    def resume_writing(self):
        self._ssl.resume_writing()

    def eof_received(self):
        return self._ssl.eof_received()

    def data_received(self, data):
        ssl_protocol = self._ssl
        view = memoryview(data)
        while view:
            buf = ssl_protocol.get_buffer(len(view))
            n = min(len(buf), len(view))
            buf[:n] = view[:n]
            ssl_protocol.buffer_updated(n)
            view = view[n:]


def make_ssl_transport(loop, sock, app_protocol, sslcontext, waiter, *,
                       server_side=False, server_hostname=None, server=None):
    """Wrap ``sock`` in TLS and return the app-facing SSL transport.

    ``waiter`` (client side) is resolved by SSLProtocol once the handshake
    completes; on the server side pass ``None`` and rely on connection_made.
    """
    ssl_protocol = SSLProtocol(
        loop, app_protocol, sslcontext, waiter,
        server_side=server_side, server_hostname=server_hostname,
    )
    _new_transport(loop, sock, _SSLBufferBridge(ssl_protocol), server=server)
    return ssl_protocol._get_app_transport()
