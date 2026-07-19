"""TLS over the native transport, via the stdlib SSLProtocol bridge.

Exercises both directions on zioloop: a TLS server (create_server/start_server
ssl=) and a TLS client (create_connection/open_connection ssl=).
"""

import asyncio
import shutil
import ssl
import subprocess

import pytest

import zioloop


@pytest.fixture(scope="module")
def certs(tmp_path_factory):
    if shutil.which("openssl") is None:
        pytest.skip("openssl not available to generate a test certificate")
    d = tmp_path_factory.mktemp("tls")
    cert, key = d / "cert.pem", d / "key.pem"
    subprocess.run(
        ["openssl", "req", "-x509", "-newkey", "rsa:2048",
         "-keyout", str(key), "-out", str(cert),
         "-days", "1", "-nodes", "-subj", "/CN=localhost"],
        check=True, capture_output=True,
    )
    return str(cert), str(key)


def _server_ctx(certs):
    cert, key = certs
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(cert, key)
    return ctx


def _client_ctx():
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    return ctx


def test_tls_roundtrip(certs):
    async def main():
        async def handle(reader, writer):
            data = await reader.read(100)
            writer.write(b"echo:" + data)
            await writer.drain()
            writer.close()

        server = await asyncio.start_server(handle, "127.0.0.1", 0, ssl=_server_ctx(certs))
        port = server.sockets[0].getsockname()[1]

        reader, writer = await asyncio.open_connection(
            "127.0.0.1", port, ssl=_client_ctx(), server_hostname="localhost")
        sslobj = writer.get_extra_info("ssl_object")
        assert sslobj is not None and sslobj.version().startswith("TLS")
        writer.write(b"hello tls")
        await writer.drain()
        resp = await reader.read(100)
        writer.close()
        try:
            await writer.wait_closed()
        except (ssl.SSLError, OSError):
            pass
        server.close()
        await server.wait_closed()
        return resp

    loop = zioloop.new_event_loop()
    try:
        resp = loop.run_until_complete(main())
    finally:
        loop.close()
    assert resp == b"echo:hello tls"


def test_tls_client_rejects_bad_cert(certs):
    """A verifying client must reject the self-signed cert."""
    async def main():
        async def handle(reader, writer):
            writer.close()

        server = await asyncio.start_server(handle, "127.0.0.1", 0, ssl=_server_ctx(certs))
        port = server.sockets[0].getsockname()[1]
        strict = ssl.create_default_context()  # verifies hostname + chain
        try:
            with pytest.raises(ssl.SSLError):
                await asyncio.open_connection(
                    "127.0.0.1", port, ssl=strict, server_hostname="localhost")
        finally:
            server.close()
            await server.wait_closed()

    loop = zioloop.new_event_loop()
    try:
        loop.run_until_complete(main())
    finally:
        loop.close()
