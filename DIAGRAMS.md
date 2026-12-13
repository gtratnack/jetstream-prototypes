# Diagrams

Status as of 2026-12-13, based on the code, `bench/RESULTS.md`, and end-to-end runs. Login and permissions are under
[Authentication and authorization](#authentication-and-authorization).

## Architecture

Green: seen working. Since authentication was added, the UI code has run under Node only, not in a real browser.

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

    UI -- "cmd.userId.order.place<br/>(WebSocket via :3000/nats)" --> COMMANDS
    COMMANDS --> GO
    GO -- "evt.userId.order.placed<br/>evt.userId.inventory.reserve" --> EVENTS
    EVENTS -- "evt.*.inventory.reserve" --> CPP
    CPP -- "evt.userId.inventory.reserved" --> EVENTS
    EVENTS -- "evt.userId.>" --> UI
    EVENTS -- "evt.>" --> PY

    classDef seen fill:#d4f4dd,stroke:#26a269,color:#000
    class UI,COMMANDS,EVENTS,GO,CPP,PY seen
```

Test orders were placed from the UI and with the `nats` CLI.

## Authentication and authorization

### Who connects, and how

```mermaid
flowchart LR
    B["Browser"]
    subgraph ORIGIN["One origin: localhost:3000 (nginx)"]
        PAGE["Page"]
        AP["/auth/"]
        WS["/nats"]
    end
    KC["Keycloak :8081<br/>users and passwords"]
    AS["Auth service (Go)<br/>sessions and permissions"]
    NATS["NATS"]
    SVC["orchestrator, processor"]
    ADM["setup, NUI, replay.py"]

    B --> PAGE
    B -- "log in" --> KC
    B --> AP --> AS
    B -- "WebSocket + cookie" --> WS --> NATS
    AS -- "OIDC code exchange" --> KC
    NATS <-- "auth callout" --> AS
    SVC -- "NKey, limited subjects<br/>(no callout)" --> NATS
    ADM -- "admin NKey, everything<br/>(no callout)" --> NATS
```

### 1. Login: getting the session cookie

```mermaid
sequenceDiagram
    autonumber
    actor B as Browser
    participant A as Auth service
    participant K as Keycloak

    B->>A: GET /auth/login
    A-->>B: Redirect to Keycloak (state, nonce, PKCE challenge) + login_state cookie
    B->>K: Username and password
    K-->>B: Redirect to /auth/callback (code, state)
    B->>A: GET /auth/callback
    A->>A: State matches the login_state cookie?
    A->>K: Exchange code + PKCE verifier
    K-->>A: ID token
    A->>A: Verify signature and nonce, create session
    A-->>B: Set-Cookie nats_token (HttpOnly, SameSite=Strict)
    B->>A: GET /auth/me
    A-->>B: userId and name (no token)
```

### 2. Connecting: cookie to NATS permissions

```mermaid
sequenceDiagram
    autonumber
    participant B as Browser
    participant N as NATS
    participant A as Auth service

    B->>N: WebSocket handshake at /nats (cookie, Origin)
    N->>N: Origin in allowed_origins?
    B->>N: CONNECT (no credentials)
    N->>A: $SYS.REQ.USER.AUTH (auth_token = cookie value)
    alt session is valid
        A-->>N: Signed user JWT (account APP, subjects, expiry)
        N-->>B: Connected
    else unknown, expired or logged out
        A-->>N: Error
        N-->>B: Authorization Violation
    end
```

### 3. Authorization: what a browser user may do

```mermaid
flowchart LR
    U["Browser user alice"]
    U -- "publish" --> OK1["cmd.alice.order.place"]
    U -- "subscribe" --> OK2["evt.alice.>"]
    U -- "subscribe" --> OK3["_INBOX_alice.><br/>replies and publish acks"]
    U -. "refused" .-> NO1["other users' subjects"]
    U -. "refused" .-> NO2["$JS.API.><br/>streams and consumers"]

    classDef allow fill:#d4f4dd,stroke:#26a269,color:#000
    classDef deny fill:#f8d7da,stroke:#c01c28,color:#000
    class OK1,OK2,OK3 allow
    class NO1,NO2 deny
```

`alice` stands for the Keycloak user id.

### 4. Token expiry and logout

```mermaid
sequenceDiagram
    autonumber
    participant B as Browser
    participant N as NATS
    participant A as Auth service

    Note over B,N: Connected. The user JWT lasts 5 minutes.
    N-->>B: User Authentication Expired, disconnect
    B->>N: Reconnect (same cookie)
    N->>A: Auth callout
    A-->>N: New user JWT
    N-->>B: Connected again
    B->>A: POST /auth/logout
    A->>A: Delete session
    A-->>B: Clear cookie
    B->>B: Close the NATS connection
    Note over B,N: Another open tab stays connected until its JWT expires.
    N-->>B: That tab: expired, disconnect
    B->>N: Reconnect
    N->>A: Auth callout
    A-->>N: No valid session
    N-->>B: Authorization Violation, page shows "Log in"
```

## Done and next

```mermaid
flowchart TD
    subgraph DONE["Done"]
        A["Services scaffolded<br/>and message contract written"]
        B["Compose stack started,<br/>streams created"]
        F["C++ processor built,<br/>orders run end to end"]
        C["Benchmarks: NATS, ZMQ, gRPC"]
        D["Comparison: JetStream vs Redpanda"]
        G["Authentication and<br/>per-user permissions"]
    end
    subgraph NEXT["Next"]
        I["Try the login in a real browser"]
        H["Make the ts field one format<br/>(Go: text, C++: milliseconds)"]
    end
    subgraph LATER["Optional: benchmark gaps"]
        J["Re-check suspect small-burst<br/>JS async cells"]
        K["Measure strict async<br/>at 10,000+ messages"]
    end

    A --> B
    B --> F
    F --> H
    F --> G
    G --> I
    C --> J
    D --> K
```
