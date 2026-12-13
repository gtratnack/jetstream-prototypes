# Message contract

| Stream     | Subject                  | Producer     | Consumer(s)            | Payload |
|------------|--------------------------|--------------|------------------------|---------|
| COMMANDS   | `cmd.order.place`        | UI           | Go orchestrator        | `{"order_id","item","qty"}` |
| EVENTS     | `evt.order.placed`       | Go           | Python replay, UI      | `{"order_id","item","qty","ts"}` |
| EVENTS     | `evt.inventory.reserve`  | Go           | C++ processor, replay  | `{"order_id","item","qty","ts"}` |
| EVENTS     | `evt.inventory.reserved` | C++          | Python replay, UI      | `{"order_id","item","qty","ts","worker"}` |

- Event `Nats-Msg-Id` is `<order_id>:<subject>` so a retried publish is deduplicated by the EVENTS stream.
- COMMANDS uses work-queue retention (handled once). EVENTS uses limits retention (24h) so it can be replayed.
- Durable consumers: `orchestrator` (COMMANDS), `processor` (EVENTS, filter `evt.inventory.reserve`).
- Python replay uses an ephemeral ordered consumer; it never affects the durable ones.
