CREATE TABLE IF NOT EXISTS rate_limit_rules (
    id BIGSERIAL PRIMARY KEY,
    name TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    algorithm TEXT NOT NULL,
    limit_value BIGINT NOT NULL,
    window_seconds BIGINT NOT NULL,
    burst BIGINT NOT NULL,
    segment_seconds BIGINT NOT NULL,
    route_class TEXT NOT NULL,
    failure_mode TEXT NOT NULL,
    async_topic TEXT NOT NULL,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS route_bindings (
    id BIGSERIAL PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    route_key TEXT NOT NULL,
    rule_id BIGINT NOT NULL REFERENCES rate_limit_rules(id) ON DELETE CASCADE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (tenant_id, route_key)
);

CREATE TABLE IF NOT EXISTS subjects (
    id BIGSERIAL PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    subject_key TEXT NOT NULL,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (tenant_id, subject_key)
);

CREATE TABLE IF NOT EXISTS rule_versions (
    id BIGSERIAL PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    route_key TEXT NOT NULL,
    rule_id BIGINT NOT NULL REFERENCES rate_limit_rules(id) ON DELETE CASCADE,
    version BIGINT NOT NULL,
    snapshot JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (tenant_id, route_key, version)
);

CREATE TABLE IF NOT EXISTS rule_outbox (
    id BIGSERIAL PRIMARY KEY,
    event_type TEXT NOT NULL,
    rule_id BIGINT NOT NULL REFERENCES rate_limit_rules(id) ON DELETE CASCADE,
    tenant_id TEXT NOT NULL,
    route_key TEXT NOT NULL,
    payload JSONB NOT NULL,
    processed_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS throttle_events (
    id BIGSERIAL PRIMARY KEY,
    event_id TEXT NOT NULL UNIQUE,
    request_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    subject_id TEXT NOT NULL,
    route_key TEXT NOT NULL,
    algorithm TEXT NOT NULL,
    route_class TEXT NOT NULL,
    failure_mode TEXT NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS benchmark_runs (
    id BIGSERIAL PRIMARY KEY,
    name TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    route_prefix TEXT NOT NULL,
    concurrency INTEGER NOT NULL,
    duration_seconds INTEGER NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS benchmark_results (
    id BIGSERIAL PRIMARY KEY,
    run_id BIGINT NOT NULL REFERENCES benchmark_runs(id) ON DELETE CASCADE,
    algorithm TEXT NOT NULL,
    route_key TEXT NOT NULL,
    requests BIGINT NOT NULL,
    allowed BIGINT NOT NULL,
    throttled BIGINT NOT NULL,
    errors BIGINT NOT NULL,
    p50_millis DOUBLE PRECISION NOT NULL,
    p95_millis DOUBLE PRECISION NOT NULL,
    p99_millis DOUBLE PRECISION NOT NULL,
    mean_millis DOUBLE PRECISION NOT NULL,
    overshoot BIGINT NOT NULL,
    false_throttle_rate DOUBLE PRECISION NOT NULL,
    raw_json JSONB NOT NULL,
    markdown_summary TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
