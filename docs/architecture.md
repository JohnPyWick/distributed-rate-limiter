# Architecture

## Components

```mermaid
flowchart LR
    Client --> Gateway
    Gateway --> Redis["Redis + Lua"]
    Gateway --> Upstream["Mock Upstream / API Service"]
    Gateway --> Kafka["Kafka Topics"]
    Admin --> Postgres["PostgreSQL"]
    RuleSync["Rule Sync Worker"] --> Postgres
    RuleSync --> Redis
    RuleSync --> Kafka
    ThrottleWorker["Throttle Worker"] --> Kafka
    ThrottleWorker --> Postgres
    Prometheus --> Gateway
    Prometheus --> RuleSync
    Prometheus --> ThrottleWorker
    Grafana --> Prometheus
```

## Request flow

```mermaid
sequenceDiagram
    participant C as Client
    participant G as Gateway
    participant R as Redis/Lua
    participant K as Kafka
    participant U as Upstream

    C->>G: HTTP request
    G->>R: EVALSHA algorithm script
    alt Allowed
        R-->>G: allow + remaining + reset
        G->>U: Proxy request
        U-->>G: Upstream response
        G-->>C: 2xx + X-Ratelimit-* headers
    else Throttled
        R-->>G: deny + retry_after
        opt buffered-demo route
            G->>K: rate-limit.throttled event
        end
        G-->>C: 429 + X-Ratelimit-Retry-After
    end
```

## Rule propagation flow

```mermaid
sequenceDiagram
    participant A as Admin API
    participant P as PostgreSQL
    participant W as Rule Sync Worker
    participant R as Redis
    participant K as Kafka

    A->>P: Insert rule + route binding + version + outbox
    W->>P: Poll unprocessed outbox rows
    P-->>W: Pending events
    W->>P: Load active snapshot
    W->>R: Write rlcfg snapshot + version
    W->>R: Publish invalidation
    W->>K: rate-limit.rule-sync event
    W->>P: Mark outbox processed
```

## Why this makes a good showcase

- The gateway is intentionally custom so you can explain middleware ordering, descriptor extraction, and reverse proxy behavior.
- Redis and Lua provide a clean story for atomic distributed coordination under high concurrency.
- The control plane and data plane are separated, which lets you talk about consistency, propagation delay, and reconciliation.
- Kafka and workers turn rejected traffic into observable events instead of black holes.
- The benchmark runner plus dashboards make the algorithm tradeoffs visible instead of theoretical.
