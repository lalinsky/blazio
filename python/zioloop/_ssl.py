"""TLS support built on the stdlib's loop-agnostic ``asyncio.sslproto``.

``SSLProtocol`` wraps any transport with an in-memory ``ssl.MemoryBIO``: it sits
as the *protocol* on our raw native transport, drives the handshake, and hands
the app an ``_SSLProtocolTransport`` that encrypts on write and decrypts on
read. It is a ``BufferedProtocol``, and our native transport drives buffered
protocols directly (get_buffer/buffer_updated), so it plugs straight in.
"""

from __future__ import annotations

import ssl as _ssl
from asyncio.sslproto import SSLProtocol

from ._transport import _new_transport


def default_client_context():
    return _ssl.create_default_context()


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
    _new_transport(loop, sock, ssl_protocol, server=server)
    return ssl_protocol._get_app_transport()
