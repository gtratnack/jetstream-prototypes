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

Generate the dev NKeys once (writes `.env` and `secrets/`, both gitignored):

```bash
./scripts/gen-keys.sh
```

If containers from before authentication was added still exist, remove them first with `podman compose down`.

```bash
podman compose up -d --build  # nats, keycloak, auth, stream setup, NUI (:31311), UI (:3000)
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

Open http://localhost:3000, log in as `alice` / `alice` or `bob` / `bob`, and place an order. Keycloak takes a
little while to start; until then login returns 502. In NUI, add a connection to `nats://nats:4222` with the NKey
seed in `secrets/admin.nk`.

## Authentication and authorization

```
browser ──login──▶ auth service ◀──▶ Keycloak (:8081)
        ◀─ Set-Cookie nats_token (HttpOnly)
browser ──ws /nats + cookie──▶ NATS ──auth callout──▶ auth service
                               NATS ◀─ signed user JWT (subjects, expiry)
```

| Who | Logs in with | May |
|---|---|---|
| Browser user | Keycloak, then session cookie | publish `cmd.<userId>.order.place`; subscribe `evt.<userId>.>` and `_INBOX_<userId>.>` |
| orchestrator, processor | NKey | only the subjects and JetStream API calls each needs (`nats/nats-server.conf`) |
| setup, NUI, replay.py | admin NKey | everything |

- nginx serves the page, `/auth/` and `/nats` from one origin, so the cookie reaches all three.
- The user JWT lasts 5 minutes (`JWT_TTL`). NATS then disconnects the browser, which reconnects and is checked again.
  Events published during that brief reconnect are not shown, because the page uses plain subscriptions.
- Logging out ends the app session. A connection opened elsewhere with it lasts until its JWT expires, and the
  Keycloak single sign-on session stays, so "Log in" may not ask for a password again.

Demo only. Before real use it needs TLS (the cookie gets `Secure` when `APP_URL` is `https://`), real Keycloak
credentials and a persistent database, and sessions stored outside the auth service's memory.

## Status

Run end to end on 2026-12-13: orders placed from the browser UI and with the `nats` CLI went through the Go
orchestrator and C++ processor, and the Python replay showed all three events for each.

Authentication was added afterwards and checked with two users: orders flowed, each user saw only their own events,
cross-user and JetStream API requests were refused, and the page's script reconnected after token expiry. The page
was run under Node with a stand-in DOM, not yet in a real browser.

If a native `nats-server` already holds port 4222, start with `NATS_PORT=14222 podman compose up -d --build` and set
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
