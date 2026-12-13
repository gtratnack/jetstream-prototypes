# JetStream prototypes

Order demo: browser UI → NATS (WebSocket) → Go orchestrator → C++ processor, with a Python replay tool.
Message contract: [EVENTS.md](EVENTS.md).

```
UI (nats.js) ──cmd.order.place──▶ COMMANDS ──▶ Go orchestrator
                                                  │ evt.order.placed, evt.inventory.reserve
                                                  ▼
UI ◀── evt.> ── EVENTS ──▶ C++ processor (durable) ──evt.inventory.reserved──▶ EVENTS
                  └──────▶ Python replay (ordered consumer, read-only)
```

## Prerequisites (Podman, rootless)

`podman compose` needs a compose provider:

```bash
sudo apt install podman-compose
```

Other tools used locally: Go (have), CMake + a C++20 compiler + git (`sudo apt install cmake`), Python 3.

## Run

```bash
podman compose up -d          # nats, stream setup, NUI (:31311), UI (:3000)
podman compose logs setup     # should show COMMANDS and EVENTS created
```

```bash
cd orchestrator-go && go run .
```

```bash
cd processor-cpp && cmake -B build && cmake --build build -j && ./build/processor
```

```bash
cd replay-py && python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python replay.py --from-seq 1 --no-follow
```

Open http://localhost:3000 and place an order. In NUI, add a connection to `nats://localhost:4222`.

## Status

Run end to end on 2026-12-13: orders placed from the browser UI and with the `nats` CLI went through the Go
orchestrator and C++ processor, and the Python replay showed all three events for each.

If a native `nats-server` already holds port 4222, change the compose mapping to `"14222:4222"` and set
`NATS_URL=nats://127.0.0.1:14222` for the Go and C++ services (`--url` for `replay.py`).

## Benchmarks (`bench/`)

Compares core NATS, JetStream (sync/async publish, acked or not), ZMQ (libzmq) and gRPC over TCP loopback.
Needs a running NATS server with JetStream, e.g. a native one on a spare port:

```bash
nats-server -js -p 14222 -sd /tmp/js-bench &
cd bench && go run . -nats-url nats://127.0.0.1:14222 -counts 500,1000,10000 -sizes 128,1024 > results.csv
```

Flags: `-transports`, `-modes throughput,latency`, `-counts`, `-sizes`, `-runs`, `-warmup`, `-js-storage file|memory`.
Throughput = first send to last receive. Latency = request/reply round trip (JetStream: publish→ack).
Core NATS, ZMQ and gRPC are not durable; only the `js-*` rows persist to disk.
