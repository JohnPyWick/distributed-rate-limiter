# Showcase-Grade Distributed Rate Limiter

A production-style Golang project that demonstrates distributed rate limiting at an API gateway using Redis and Lua, PostgreSQL-backed rule management, Kafka throttle capture, sync workers, Prometheus, Grafana, and a benchmark runner that compares five rate-limiting algorithms.

## What is included

- `gateway`: custom Go API gateway with rate-limit middleware and reverse proxying.
- `admin`: API for creating route rules and recording benchmark runs/results.
- `rule-sync-worker`: copies rule snapshots from PostgreSQL into Redis and publishes invalidation events.
- `throttle-worker`: consumes throttled request envelopes from Kafka and persists them for analytics/replay.
- `mock-upstream`: simple upstream target for local demos.
- `benchrunner`: load generator that provisions rules, exercises all algorithms, and writes JSON plus Markdown reports.
- Redis Lua implementations for fixed window, sliding window log, sliding window counter, token bucket, and GCRA.
- Docker Compose, Prometheus, Grafana dashboards, and Kubernetes manifests.

## Required client headers and throttling behavior

Allowed responses include:

- `X-Ratelimit-Limit`
- `X-Ratelimit-Remaining`

Throttled responses return:

- `429 Too Many Requests`
- `X-Ratelimit-Retry-After`
- `Retry-After`

## Local quick start

```bash
docker compose up --build
```

Create a demo rule:

```bash
curl -X POST http://localhost:8081/rules \
  -H 'Content-Type: application/json' \
  -d '{
    "name":"demo-gcra",
    "tenant_id":"demo",
    "route_key":"GET:/demo",
    "algorithm":"gcra",
    "limit":10,
    "window_seconds":60,
    "burst":10,
    "segment_seconds":30,
    "route_class":"buffered-demo",
    "failure_mode":"fail-closed",
    "async_topic":"rate-limit.throttled",
    "enabled":true
  }'
```

Send traffic through the gateway:

```bash
for i in $(seq 1 15); do
  curl -i http://localhost:8080/demo \
    -H 'X-Tenant-ID: demo' \
    -H 'X-Subject-ID: user-1'
done
```

Run the algorithm comparison benchmark:

```bash
go run ./cmd/benchrunner \
  --admin-url http://localhost:8081 \
  --gateway-url http://localhost:8080 \
  --tenant demo \
  --route-prefix /bench \
  --duration 10s \
  --concurrency 32 \
  --limit 100 \
  --window-seconds 60 \
  --burst 100
```

Reports are written to `reports/`.

## Scenario benchmark comparison

Comparing rate-limit algorithms with one benchmark is misleading. This project evaluates each algorithm under multiple scenarios so tradeoffs are visible.

### Metrics to compare

- throughput (`req/s`)
- latency (`p95`, `p99`)
- error rate (`errors / requests`)
- decision mix (`allowed` vs `throttled`)
- policy quality (`overshoot`, `false_throttle_rate` in JSON reports)

### Scenario A: throttled-path dominated

Low limit and high concurrency, so most requests are denied quickly.

Command used:

```bash
go run ./cmd/benchrunner \
  --admin-url http://localhost:8081 \
  --gateway-url http://localhost:8080 \
  --tenant demo \
  --route-prefix /bench-real-baseline \
  --duration 10s \
  --concurrency 64 \
  --limit 100 \
  --window-seconds 60 \
  --burst 100 \
  --report-dir reports/2026-04-19-baseline
```

Results (2026-04-19, local Docker on macOS):

| Algorithm | Req/s | Requests | Allowed | Throttled | Errors | P95 ms | P99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| sliding-window-counter | 25091.7 | 250917 | 100 | 250817 | 0 | 5 | 7 |
| fixed-window | 24502.9 | 245029 | 100 | 244929 | 0 | 5 | 7 |
| sliding-window-log | 24477.7 | 244777 | 100 | 244677 | 0 | 5 | 7 |
| gcra | 24089.3 | 240893 | 117 | 240776 | 0 | 6 | 7 |
| token-bucket | 23506.9 | 235069 | 116 | 234953 | 0 | 5 | 7 |

Takeaway: under deny-heavy load, all algorithms perform similarly; `sliding-window-counter` had the highest throughput in this run.

### Scenario B: allowed-heavy

Very high limit and burst, so requests mostly pass through to upstream.

Command used:

```bash
go run ./cmd/benchrunner \
  --admin-url http://localhost:8081 \
  --gateway-url http://localhost:8080 \
  --tenant demo \
  --route-prefix /bench-scn-allowed-heavy \
  --duration 10s \
  --concurrency 16 \
  --limit 1000000 \
  --window-seconds 60 \
  --burst 1000000 \
  --report-dir reports/2026-04-19-scenario-allowed-heavy
```

Results (2026-04-19, local Docker on macOS):

| Algorithm | Req/s | Requests | Allowed | Throttled | Errors | Error % | P95 ms | P99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| fixed-window | 4840.0 | 48400 | 48252 | 0 | 148 | 0.31 | 11 | 28 |
| gcra | 1174.7 | 11747 | 11417 | 0 | 330 | 2.81 | 36 | 57 |
| token-bucket | 960.9 | 9609 | 9255 | 0 | 354 | 3.68 | 37 | 46 |
| sliding-window-log | 927.2 | 9272 | 8949 | 0 | 323 | 3.48 | 38 | 49 |
| sliding-window-counter | 862.2 | 8622 | 8287 | 0 | 335 | 3.89 | 41 | 55 |

Takeaway: in this environment, `fixed-window` outperformed others on allowed-path throughput and latency.

### Scenario C: near-limit contention

Higher concurrency with finite limit and burst to create contention near policy boundaries.

Command used:

```bash
go run ./cmd/benchrunner \
  --admin-url http://localhost:8081 \
  --gateway-url http://localhost:8080 \
  --tenant demo \
  --route-prefix /bench-scn-near-limit \
  --duration 20s \
  --concurrency 64 \
  --limit 50000 \
  --window-seconds 60 \
  --burst 1000 \
  --report-dir reports/2026-04-19-scenario-near-limit
```

Results (2026-04-19, local Docker on macOS):

| Algorithm | Req/s | Requests | Allowed | Throttled | Errors | Error % | P95 ms | P99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| fixed-window | 2467.5 | 49350 | 44635 | 0 | 4715 | 9.55 | 113 | 200 |
| sliding-window-counter | 1910.3 | 38206 | 31088 | 0 | 7118 | 18.63 | 119 | 183 |
| token-bucket | 1501.2 | 30025 | 23024 | 0 | 7001 | 23.32 | 125 | 190 |
| gcra | 873.0 | 17461 | 9189 | 0 | 8272 | 47.37 | 153 | 220 |
| sliding-window-log | 833.4 | 16667 | 9545 | 0 | 7122 | 42.73 | 158 | 243 |

Takeaway: with contention in this local setup, `fixed-window` and `sliding-window-counter` handled throughput and latency better than the others.

### Reproducibility notes

- Environment: single-host Docker Compose on macOS.
- Results are environment-specific; do not extrapolate directly to clustered production.
- Use the JSON files under each `reports/2026-04-19-*` directory for full metric fields.
- For larger-scale claims (for example 200k+/s), run distributed load generation against multiple gateway instances.

## Observability

- Prometheus: [http://localhost:9090](http://localhost:9090)
- Grafana: [http://localhost:3000](http://localhost:3000)
  - username: `admin`
  - password: `admin`

## Design notes

- Redis is the centralized decision store so all quota mutations happen atomically via Lua and avoid cross-instance race conditions.
- PostgreSQL is the durable control plane for rules, versions, benchmark metadata, and captured throttle events.
- Kafka stores throttle envelopes and rule-sync notifications so dropped requests are visible, replayable, and auditable.
- The project defaults to a single-region, multi-AZ mental model with a Redis key format that is cluster-friendly via tenant hash tags.

More detail and diagrams live in `docs/architecture.md`.
