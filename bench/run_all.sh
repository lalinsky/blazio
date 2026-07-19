#!/bin/bash
# Run the three HTTP benchmarks (plain raw-socket, aiohttp, uvicorn) across all
# available loops and collect results + teardown-error counts.
cd /home/lukas/projects/zioloop
export PYTHONPATH=python
PY=.venv/bin/python
OUT=/tmp/bench_all_out.txt
: > "$OUT"

pkill -9 -f 'http_server|aiohttp_server|uvicorn_server' 2>/dev/null
sleep 1

for server in http_server.py aiohttp_server.py uvicorn_server.py; do
  echo "############################################################" >> "$OUT"
  echo "### $server" >> "$OUT"
  echo "############################################################" >> "$OUT"
  err=/tmp/bench_${server%.py}_err.txt
  $PY bench/bench_http.py "$server" >> "$OUT" 2> "$err"
  echo ">>> teardown errors (BADF/panics/SQE): $(grep -c 'BADF\|unexpected error\|Failed to get io_uring' "$err")" >> "$OUT"
  echo >> "$OUT"
  pkill -9 -f 'http_server|aiohttp_server|uvicorn_server' 2>/dev/null
  sleep 1
done
echo "ALL DONE" >> "$OUT"
