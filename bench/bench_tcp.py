"""TCP echo throughput vs concurrency: roundtrips/second on localhost.

The server under test runs in its own subprocess (bench/echo_server.py) on the
chosen loop, so we measure the *server* loop handling N concurrent connections.
The load is generated here by N blocking-socket threads doing closed-loop
ping-pong -- identical for every server, so the comparison is fair. We sweep
concurrency to show scaling (this is where io_uring vs epoll diverges).

    PYTHONPATH=python .venv/bin/python bench/bench_tcp.py

Both the load generator and the server subprocess run under the same
interpreter (use the venv that has uvloop/rsloop installed).
"""

import os
import socket
import subprocess
import sys
import threading
import time

MSG = b"x" * 1024
DURATION = 2.0
CONCURRENCIES = [1, 10, 50, 200, 500]
HERE = os.path.dirname(os.path.abspath(__file__))


def load(port, concurrency, duration):
    """Open `concurrency` connections, ping-pong for `duration`s, return
    roundtrips/second measured over the steady-state window."""
    conns = []
    for _ in range(concurrency):
        s = socket.create_connection(("127.0.0.1", port))
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        conns.append(s)

    counts = [0] * concurrency
    n = len(MSG)
    stop = threading.Event()
    start = threading.Barrier(concurrency + 1)

    def worker(i, s):
        start.wait()  # release all threads together
        c = 0
        try:
            while not stop.is_set():
                s.sendall(MSG)
                got = 0
                while got < n:
                    b = s.recv(n - got)
                    if not b:
                        return
                    got += len(b)
                c += 1
        except OSError:
            pass
        finally:
            counts[i] = c

    threads = [threading.Thread(target=worker, args=(i, conns[i])) for i in range(concurrency)]
    for t in threads:
        t.start()
    start.wait()
    t0 = time.perf_counter()
    time.sleep(duration)
    stop.set()
    for t in threads:
        t.join()
    dt = time.perf_counter() - t0
    for s in conns:
        s.close()
    return sum(counts) / dt


def start_server(name):
    env = dict(os.environ)
    env["PYTHONPATH"] = os.path.join(HERE, "..", "python")
    p = subprocess.Popen(
        [sys.executable, os.path.join(HERE, "echo_server.py"), name],
        stdout=subprocess.PIPE,
        env=env,
        text=True,
    )
    port = int(p.stdout.readline())
    time.sleep(0.3)  # let the loop start accepting
    return p, port


def available_loops():
    loops = ["asyncio"]
    for name in ("uvloop", "rsloop"):
        try:
            __import__(name)
            loops.append(name)
        except ImportError:
            pass
    loops.append("zioloop")
    return loops


def main():
    loops = available_loops()
    print(f"msg={len(MSG)}B duration={DURATION}s  (roundtrips/s)\n")
    print(f"{'conns':>6} " + " ".join(f"{name:>12}" for name in loops))

    table = {}
    for c in CONCURRENCIES:
        row = {}
        for name in loops:
            p, port = start_server(name)
            try:
                row[name] = load(port, c, DURATION)
            except Exception as e:  # noqa: BLE001
                row[name] = float("nan")
                print(f"  {name} @ {c}: FAILED {e!r}", file=sys.stderr)
            finally:
                p.terminate()
                p.wait()
        table[c] = row
        print(f"{c:>6} " + " ".join(f"{row[name]:>12,.0f}" for name in loops))

    if "uvloop" in loops:
        print("\nzioloop vs uvloop by concurrency:")
        for c in CONCURRENCIES:
            u, z = table[c].get("uvloop"), table[c].get("zioloop")
            if u and z:
                print(f"  {c:>4} conns: {z / u:.2f}x")


if __name__ == "__main__":
    main()
