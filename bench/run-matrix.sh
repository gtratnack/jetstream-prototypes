#!/bin/bash
# Full matrix against a native nats-server whose store is on the real filesystem (not tmpfs).
set -u
cd "$(dirname "$0")"
STORE="${STORE:-$HOME/.cache/js-bench-store}"
PORT="${PORT:-14222}"
BIN="${BIN:-./bench-bin}"
mkdir -p results "$STORE"
go build -o "$BIN" . || exit 1

nats-server -js -p "$PORT" -sd "$STORE" >results/nats-server.log 2>&1 &
SRV=$!
trap 'kill $SRV 2>/dev/null; wait $SRV 2>/dev/null' EXIT
sleep 1.5

URL="nats://127.0.0.1:$PORT"
SIZES=128,1024,16384
"$BIN" -nats-url "$URL" -modes throughput -counts 500,1000,10000,100000 -sizes $SIZES -runs 3 -warmup 1 > results/throughput.csv 2> results/throughput.err
"$BIN" -nats-url "$URL" -modes latency    -counts 500,1000,10000        -sizes $SIZES -runs 3 -warmup 1 > results/latency.csv    2> results/latency.err
echo finished > results/DONE
