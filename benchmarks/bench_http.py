"""Real HTTP benchmark: drive each loop's keep-alive server with `wrk` and
report requests/sec plus p50/p90/p99 latency, swept over connection counts.

    PYTHONPATH=python .venv/bin/python benchmarks/bench_http.py

Pass a server to benchmark: mini_http_server.py (transport/protocol, no
framework; the default) or uvicorn_server.py (ASGI). The server runs in its own
subprocess on the loop under test; wrk (external, compiled) holds `-c` keep-alive
connections, so this is a realistic measurement with honest latency
distributions. Requires `wrk` on PATH.

Each run is preceded by a settle delay (SETTLE) so residue from the previous run
(TIME_WAIT sockets, CPU frequency ramp, teardown) doesn't bleed into the next.
"""

import os
import re
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
# Which server to benchmark: mini_http_server.py (no framework) by default, or
# pass uvicorn_server.py for the ASGI case.
SERVER = sys.argv[1] if len(sys.argv) > 1 else "mini_http_server.py"
CONNS = [10, 100, 500]
# Long enough that connection-establishment ramp (the server accepts one conn
# per loop iteration, so a burst of N connections takes a moment) is a
# negligible fraction of the measured requests. Short runs (~5s) at high
# concurrency report a p99 dominated by that ramp, not steady state.
DURATION = 20
BODY = 1024
SETTLE = 30  # seconds to wait before each run


def to_ms(s):
    s = s.strip()
    if s.endswith("us"):
        return float(s[:-2]) / 1000.0
    if s.endswith("ms"):
        return float(s[:-2])
    if s.endswith("s"):
        return float(s[:-1]) * 1000.0
    return float(s)


def start_server(name):
    env = dict(os.environ)
    env["PYTHONPATH"] = os.path.join(HERE, "..", "python")
    p = subprocess.Popen(
        [sys.executable, os.path.join(HERE, SERVER), name, str(BODY)],
        stdout=subprocess.PIPE,
        env=env,
        text=True,
    )
    line = p.stdout.readline().strip()
    if not line:
        p.terminate()
        p.wait()
        raise RuntimeError(f"{SERVER} ({name}) failed to start")
    time.sleep(0.3)
    return p, int(line)


def run_wrk(port, conns, duration):
    threads = min(8, conns)
    out = subprocess.run(
        ["wrk", f"-t{threads}", f"-c{conns}", f"-d{duration}s", "--latency",
         f"http://127.0.0.1:{port}/"],
        capture_output=True, text=True,
    ).stdout
    rps = re.search(r"Requests/sec:\s+([\d.]+)", out)

    def pct(p):
        m = re.search(rf"^\s+{p}%\s+([\d.]+\w+)", out, re.M)
        return to_ms(m.group(1)) if m else float("nan")

    return (float(rps.group(1)) if rps else float("nan"), pct(50), pct(90), pct(99))


def available_loops():
    loops = ["asyncio"]
    try:
        __import__("uvloop")
        loops.append("uvloop")
    except ImportError:
        pass
    loops.append("blazio")
    return loops


def main():
    if subprocess.run(["which", "wrk"], capture_output=True).returncode != 0:
        sys.exit("wrk not found on PATH")
    loops = available_loops()
    print(f"server={SERVER}  {BODY}B body, {DURATION}s/run\n")
    for conns in CONNS:
        print(f"=== {conns} connections ===")
        print(f"{'loop':>10} {'req/s':>12} {'p50 ms':>9} {'p90 ms':>9} {'p99 ms':>9}")
        rps_by_loop = {}
        for name in loops:
            p, port = start_server(name)
            try:
                time.sleep(SETTLE)  # let the machine settle before measuring
                rps, p50, p90, p99 = run_wrk(port, conns, DURATION)
            finally:
                p.terminate()
                p.wait()
            rps_by_loop[name] = rps
            print(f"{name:>10} {rps:>12,.0f} {p50:>9.2f} {p90:>9.2f} {p99:>9.2f}")
        if "uvloop" in rps_by_loop and "blazio" in rps_by_loop:
            print(f"  blazio vs uvloop: {rps_by_loop['blazio'] / rps_by_loop['uvloop']:.2f}x")
        print()


if __name__ == "__main__":
    main()
