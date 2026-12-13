# Benchmark results (single run of the matrix, 2026-12-12)

Setup: WSL2 (12 cores), native `nats-server` 2.10.27 (apt) on loopback, JetStream file store on the real
filesystem (not tmpfs), everything over TCP loopback, 1 warm-up + 3 measured runs per cell, medians shown.
Raw data: `results/throughput.csv`, `results/latency.csv`. Re-run with `./run-matrix.sh`.

Durability: only the `js-*` rows persist to disk. core NATS, ZMQ and gRPC are in-memory only.

## Throughput, messages/s (k = thousand), 100,000-message burst

| payload | core NATS | JS async (acked) | JS async (no ack) | JS sync | ZMQ | gRPC (1 stream) |
|---|---|---|---|---|---|---|
| 128 B  | 2998k | 102k | 154k | 6k | 2664k | 1140k |
| 1 KB   | 1285k | 83k  | 143k | 6k | 439k  | 564k  |
| 16 KB  | 122k  | 29k  | 33k  | 5k | 35k   | 64k   |

10,000-message burst is within about 25% of the above for core/ZMQ/gRPC at every size.

## Request/reply latency, p50 / p99 in microseconds (10,000 requests)

| payload | core NATS request | JS sync publish→ack | ZMQ REQ/REP | gRPC unary |
|---|---|---|---|---|
| 128 B  | 235 / 300 | 158 / 213 | 127 / 183 | 119 / 230 |
| 1 KB   | 242 / 343 | 161 / 220 | 105 / 175 | 120 / 266 |
| 16 KB  | 268 / 347 | 180 / 254 | 131 / 215 | 141 / 393 |

## Caveats

- **Suspect cells:** for `js-async` and `js-async-noack` at 500 messages (all sizes) and 1,000 messages at 128 B,
  the consumer counted more messages than were published (up to about 2x). It did not reproduce in three
  reruns, so those cells are unreliable; ignore the small-burst JetStream-async rows. Counts at 10,000+ were exact.
  (`BENCH_DEBUG=1` prints stream and consumer counters per run.)
- **ZMQ at 1 KB+ is probably understated.** The pebbe/zmq4 binding makes one cgo call per message, and the
  high-water mark is 100,000 messages. Treat ZMQ numbers at larger sizes as a lower bound for libzmq.
- gRPC throughput is one client-streaming RPC with a raw-bytes codec (no protobuf cost).
- Loopback only: real networks narrow the gap, and the extra broker hop costs more across hosts.
- Core NATS request/reply is slowest per call because the request and reply each cross the server (4 TCP legs
  instead of 2). That is the "server in the path" cost; JetStream publish→ack is one round trip to the server.

# JetStream vs Redpanda (Kafka API), single node

Redpanda v26.3.2 in Podman (host network, `--smp 2 --memory 2G`), one topic/one partition/RF1, `acks=all`,
no compression; JetStream R1 stream, native nats-server 2.10.27. Both on the same WSL2 disk. Medians of 3 runs.
Redpanda was run **without** `--unsafe-bypass-fsync` (the `dev-container` default bypasses fsync and was discarded).
Raw data: `results/compare/`. Re-run: `./run-compare.sh`.

Pairings: **relaxed** = JetStream default `sync_interval` vs Redpanda `write_caching=true` (ack before fsync);
**strict** = `sync_interval: always` vs `write_caching=false` (fsync before ack).

## Relaxed (ack before fsync), msg/s, 100,000-message burst (sync rows: 10,000)

| payload | JS async | Kafka async | JS sync | Kafka sync | JS publish→ack p50 | Kafka produce→ack p50 |
|---|---|---|---|---|---|---|
| 128 B  | 102k | 1913k | 6.4k | 2.5k | 151 µs | 404 µs |
| 1 KB   | 94k  | 314k  | 6.2k | 2.3k | 156 µs | 482 µs |
| 16 KB  | 30k  | 17k   | 4.8k | 2.2k | 172 µs | 499 µs |

## Strict (fsync before ack), msg/s

| payload | JS async (1,000 msgs) | Kafka async (100,000) | JS sync | Kafka sync | JS ack p50 | Kafka ack p50 |
|---|---|---|---|---|---|---|
| 128 B  | 0.7k | 1621k | 0.2k | 0.4k | 4.5 ms | 2.4 ms |
| 1 KB   | 0.6k | 300k  | 0.2k | 0.3k | 4.5 ms | 2.4 ms |
| 16 KB  | 0.6k | 4.8k  | 0.2k | 0.2k | 4.9 ms | 4.7 ms |

## Caveats

- **JetStream strict async only completed at 1,000 messages.** At 10,000+ the harness aborted with
  "stalled with too many outstanding async published messages" (async max-pending 4096): acks were arriving at under
  1k/s. Those cells have no data; the stall limit may need raising to measure them.
- The disk is WSL2's virtual disk, so fsync is slow (about 4.5 ms for JetStream). Absolute strict numbers are
  environment-specific; the ratio is the useful part.
- Redpanda ran with `--smp 2` and one partition, so it is capped near 300 MB/s here; it would scale with more
  cores and partitions. JetStream is R1; R3 clusters for both systems will change the picture.
- Throughput for Kafka includes the consumer path (producer start to last record consumed), same as the NATS rows.
