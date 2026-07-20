"""Minimal HTTP server on the Transport/Protocol layer (no framework), to
isolate transport cost from framework cost. A trivial Protocol writes a fixed
response from data_received."""
import asyncio, sys

class HttpProto(asyncio.Protocol):
    def __init__(self, resp):
        self.resp = resp; self.buf = bytearray(); self.transport = None
    def connection_made(self, transport): self.transport = transport
    def data_received(self, data):
        self.buf += data
        while True:
            i = self.buf.find(b"\r\n\r\n")
            if i < 0: break
            del self.buf[:i+4]
            self.transport.write(self.resp)
    def connection_lost(self, exc): pass

async def serve(body):
    loop = asyncio.get_running_loop()
    resp = (b"HTTP/1.1 200 OK\r\nContent-Length: " + str(body).encode() +
            b"\r\nConnection: keep-alive\r\n\r\n" + b"x"*body)
    server = await loop.create_server(lambda: HttpProto(resp), "127.0.0.1", 0)
    print(server.sockets[0].getsockname()[1], flush=True)
    await asyncio.Event().wait()

def main():
    name = sys.argv[1]; body = int(sys.argv[2]) if len(sys.argv)>2 else 1024
    if name=="uvloop": import uvloop; asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())
    elif name=="blazio": import blazio; asyncio.set_event_loop_policy(blazio.EventLoopPolicy())
    elif name!="asyncio": raise SystemExit(name)
    try: asyncio.run(serve(body))
    except KeyboardInterrupt: pass
main()
