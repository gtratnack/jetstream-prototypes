# Diagrams

Status as of 2026-12-13, based on the code, `bench/RESULTS.md`, and an end-to-end run.

## Architecture

Green: seen working.

```mermaid
flowchart LR
    UI["Browser UI (nats.js)<br/>served on :3000"]
    subgraph NATS["NATS JetStream"]
        COMMANDS[("COMMANDS<br/>work queue")]
        EVENTS[("EVENTS<br/>kept 24h")]
    end
    GO["Go orchestrator<br/>durable: orchestrator"]
    CPP["C++ processor<br/>durable: processor"]
    PY["Python replay<br/>ordered consumer"]

    UI -- "cmd.order.place<br/>(WebSocket :8080)" --> COMMANDS
    COMMANDS --> GO
    GO -- "evt.order.placed<br/>evt.inventory.reserve" --> EVENTS
    EVENTS -- "evt.inventory.reserve" --> CPP
    CPP -- "evt.inventory.reserved" --> EVENTS
    EVENTS -- "evt.>" --> UI
    EVENTS -- "evt.>" --> PY

    classDef seen fill:#d4f4dd,stroke:#26a269,color:#000
    class UI,COMMANDS,EVENTS,GO,CPP,PY seen
```

Test orders were placed from the UI and with the `nats` CLI.

## Done and next

```mermaid
flowchart TD
    subgraph DONE["Done"]
        A["Services scaffolded<br/>and message contract written"]
        B["Compose stack started,<br/>streams created"]
        F["C++ processor built,<br/>orders run end to end"]
        C["Benchmarks: NATS, ZMQ, gRPC"]
        D["Comparison: JetStream vs Redpanda"]
    end
    subgraph NEXT["Next"]
        H["Make the ts field one format<br/>(Go: text, C++: milliseconds)"]
    end
    subgraph LATER["Optional: benchmark gaps"]
        J["Re-check suspect small-burst<br/>JS async cells"]
        K["Measure strict async<br/>at 10,000+ messages"]
    end

    A --> B
    B --> F
    F --> H
    C --> J
    D --> K
```
