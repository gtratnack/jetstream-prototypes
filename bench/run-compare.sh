#!/bin/bash
# JetStream vs Redpanda (Kafka API), like-for-like on durability:
#   relaxed: JetStream default sync_interval  vs  Redpanda write_caching=true  (ack before fsync)
#   strict : JetStream sync_interval=always   vs  Redpanda write_caching=false (fsync before ack)
# Needs: native nats-server, and a Redpanda container named rp-bench on 127.0.0.1:19092.
set -u
cd "$(dirname "$0")"
OUT=results/compare; mkdir -p "$OUT"
STORE="$HOME/.cache/js-bench-store"; PORT=14222; URL="nats://127.0.0.1:$PORT"
SIZES=128,1024,16384
go build -o bench-bin . || exit 1

run_phase() {   # $1=name  $2=nats sync_interval ("" = default)  $3=redpanda write caching true|false
  local name=$1 sync=$2 wc=$3
  rm -rf "$STORE"; mkdir -p "$STORE"
  cat > "$OUT/nats-$name.conf" <<CONF
port: $PORT
jetstream {
  store_dir: "$STORE"
  ${sync:+sync_interval: $sync}
}
CONF
  nats-server -c "$OUT/nats-$name.conf" >"$OUT/nats-$name.log" 2>&1 &
  local SRV=$!
  podman exec rp-bench /usr/bin/rpk cluster config set write_caching_default "$wc" >/dev/null 2>&1
  sleep 2
  local common=(-nats-url "$URL" -kafka-brokers 127.0.0.1:19092 -sizes $SIZES -runs 3 -warmup 1)
  # async / batched publishers: up to 100k messages
  ./bench-bin "${common[@]}" -transports js-async,kafka-async -modes throughput -counts 1000,10000,100000 \
      > "$OUT/$name-async.csv" 2> "$OUT/$name-async.err"
  # one-at-a-time publishers: capped at 10k messages (each waits for its own ack)
  ./bench-bin "${common[@]}" -transports js-sync,kafka-sync -modes throughput,latency -counts 1000,10000 \
      > "$OUT/$name-sync.csv" 2> "$OUT/$name-sync.err"
  kill $SRV 2>/dev/null; wait $SRV 2>/dev/null
}

run_phase relaxed ""     true
run_phase strict  always false
echo finished > "$OUT/DONE"
