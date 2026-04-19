package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/wick/showcase-rate-limiter/internal/model"
)

type Store struct {
	pool *pgxpool.Pool
}

func New(ctx context.Context, databaseURL string) (*Store, error) {
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		return nil, err
	}
	return &Store{pool: pool}, nil
}

func (s *Store) Close() {
	if s.pool != nil {
		s.pool.Close()
	}
}

func (s *Store) Ping(ctx context.Context) error {
	return s.pool.Ping(ctx)
}

func (s *Store) CreateRule(ctx context.Context, req model.RuleUpsertRequest) (model.RuleSnapshot, error) {
	if err := req.Validate(); err != nil {
		return model.RuleSnapshot{}, err
	}

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return model.RuleSnapshot{}, err
	}
	defer tx.Rollback(ctx)

	var rule model.RuleSnapshot
	err = tx.QueryRow(ctx, `
		INSERT INTO rate_limit_rules (
			name, tenant_id, algorithm, limit_value, window_seconds, burst, segment_seconds,
			route_class, failure_mode, async_topic, enabled
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
		RETURNING id, name, tenant_id, algorithm, limit_value, window_seconds, burst,
			segment_seconds, route_class, failure_mode, async_topic, enabled, created_at, updated_at
	`, req.Name, req.TenantID, req.Algorithm, req.Limit, req.WindowSeconds, req.Burst, req.SegmentSeconds,
		req.RouteClass, req.FailureMode, req.AsyncTopic, req.Enabled).
		Scan(
			&rule.ID, &rule.Name, &rule.TenantID, &rule.Algorithm, &rule.Limit, &rule.WindowSeconds,
			&rule.Burst, &rule.SegmentSeconds, &rule.RouteClass, &rule.FailureMode, &rule.AsyncTopic,
			&rule.Enabled, &rule.CreatedAt, &rule.UpdatedAt,
		)
	if err != nil {
		return model.RuleSnapshot{}, err
	}
	rule.RouteKey = req.RouteKey

	if _, err := tx.Exec(ctx, `
		INSERT INTO route_bindings (tenant_id, route_key, rule_id)
		VALUES ($1,$2,$3)
		ON CONFLICT (tenant_id, route_key)
		DO UPDATE SET rule_id = EXCLUDED.rule_id, updated_at = NOW()
	`, req.TenantID, req.RouteKey, rule.ID); err != nil {
		return model.RuleSnapshot{}, err
	}

	var version int64
	if err := tx.QueryRow(ctx, `
		SELECT COALESCE(MAX(version), 0) + 1
		FROM rule_versions
		WHERE tenant_id = $1 AND route_key = $2
	`, req.TenantID, req.RouteKey).Scan(&version); err != nil {
		return model.RuleSnapshot{}, err
	}
	rule.Version = version
	rule.SyncedAt = time.Time{}

	snapshotBytes, err := json.Marshal(rule)
	if err != nil {
		return model.RuleSnapshot{}, err
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO rule_versions (tenant_id, route_key, rule_id, version, snapshot)
		VALUES ($1,$2,$3,$4,$5::jsonb)
	`, req.TenantID, req.RouteKey, rule.ID, version, string(snapshotBytes)); err != nil {
		return model.RuleSnapshot{}, err
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO rule_outbox (event_type, rule_id, tenant_id, route_key, payload)
		VALUES ($1,$2,$3,$4,$5::jsonb)
	`, "rule.updated", rule.ID, req.TenantID, req.RouteKey, string(snapshotBytes)); err != nil {
		return model.RuleSnapshot{}, err
	}

	if err := tx.Commit(ctx); err != nil {
		return model.RuleSnapshot{}, err
	}
	return rule, nil
}

func (s *Store) ListRules(ctx context.Context) ([]model.RuleSnapshot, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT r.id, r.name, rb.tenant_id, rb.route_key, r.algorithm, r.limit_value, r.window_seconds,
			r.burst, r.segment_seconds, r.route_class, r.failure_mode, r.async_topic, r.enabled,
			COALESCE(rv.version, 0), r.created_at, r.updated_at
		FROM route_bindings rb
		JOIN rate_limit_rules r ON rb.rule_id = r.id
		LEFT JOIN LATERAL (
			SELECT version
			FROM rule_versions
			WHERE tenant_id = rb.tenant_id AND route_key = rb.route_key
			ORDER BY version DESC
			LIMIT 1
		) rv ON TRUE
		ORDER BY rb.tenant_id, rb.route_key
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []model.RuleSnapshot
	for rows.Next() {
		var rule model.RuleSnapshot
		if err := rows.Scan(
			&rule.ID, &rule.Name, &rule.TenantID, &rule.RouteKey, &rule.Algorithm, &rule.Limit,
			&rule.WindowSeconds, &rule.Burst, &rule.SegmentSeconds, &rule.RouteClass, &rule.FailureMode,
			&rule.AsyncTopic, &rule.Enabled, &rule.Version, &rule.CreatedAt, &rule.UpdatedAt,
		); err != nil {
			return nil, err
		}
		out = append(out, rule)
	}
	return out, rows.Err()
}

func (s *Store) FetchPendingOutbox(ctx context.Context, limit int) ([]model.OutboxEvent, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, event_type, rule_id, tenant_id, route_key, created_at
		FROM rule_outbox
		WHERE processed_at IS NULL
		ORDER BY id ASC
		LIMIT $1
	`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []model.OutboxEvent
	for rows.Next() {
		var evt model.OutboxEvent
		if err := rows.Scan(&evt.ID, &evt.EventType, &evt.RuleID, &evt.TenantID, &evt.RouteKey, &evt.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, evt)
	}
	return out, rows.Err()
}

func (s *Store) MarkOutboxProcessed(ctx context.Context, ids []int64) error {
	if len(ids) == 0 {
		return nil
	}
	_, err := s.pool.Exec(ctx, `
		UPDATE rule_outbox
		SET processed_at = NOW()
		WHERE id = ANY($1)
	`, ids)
	return err
}

func (s *Store) LoadRuleSnapshot(ctx context.Context, ruleID int64) (model.RuleSnapshot, error) {
	var rule model.RuleSnapshot
	err := s.pool.QueryRow(ctx, `
		SELECT r.id, r.name, rb.tenant_id, rb.route_key, r.algorithm, r.limit_value, r.window_seconds,
			r.burst, r.segment_seconds, r.route_class, r.failure_mode, r.async_topic, r.enabled,
			COALESCE(rv.version, 0), r.created_at, r.updated_at
		FROM rate_limit_rules r
		JOIN route_bindings rb ON rb.rule_id = r.id
		LEFT JOIN LATERAL (
			SELECT version
			FROM rule_versions
			WHERE rule_id = r.id AND tenant_id = rb.tenant_id AND route_key = rb.route_key
			ORDER BY version DESC
			LIMIT 1
		) rv ON TRUE
		WHERE r.id = $1
		LIMIT 1
	`, ruleID).Scan(
		&rule.ID, &rule.Name, &rule.TenantID, &rule.RouteKey, &rule.Algorithm, &rule.Limit,
		&rule.WindowSeconds, &rule.Burst, &rule.SegmentSeconds, &rule.RouteClass, &rule.FailureMode,
		&rule.AsyncTopic, &rule.Enabled, &rule.Version, &rule.CreatedAt, &rule.UpdatedAt,
	)
	if err != nil {
		return model.RuleSnapshot{}, err
	}
	return rule, nil
}

func (s *Store) LoadAllRuleSnapshots(ctx context.Context) ([]model.RuleSnapshot, error) {
	return s.ListRules(ctx)
}

func (s *Store) SaveThrottleEvent(ctx context.Context, event model.ThrottleEvent) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return err
	}
	_, err = s.pool.Exec(ctx, `
		INSERT INTO throttle_events (
			event_id, request_id, tenant_id, subject_id, route_key, algorithm,
			route_class, failure_mode, payload
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9::jsonb)
		ON CONFLICT (event_id) DO NOTHING
	`, event.EventID, event.RequestID, event.TenantID, event.SubjectID, event.RouteKey,
		event.Algorithm, event.RouteClass, event.FailureMode, string(payload))
	return err
}

func (s *Store) CreateBenchmarkRun(ctx context.Context, run model.BenchmarkRun) (model.BenchmarkRun, error) {
	err := s.pool.QueryRow(ctx, `
		INSERT INTO benchmark_runs (name, tenant_id, route_prefix, concurrency, duration_seconds)
		VALUES ($1,$2,$3,$4,$5)
		RETURNING id, created_at
	`, run.Name, run.TenantID, run.RoutePrefix, run.Concurrency, run.DurationSeconds).
		Scan(&run.ID, &run.CreatedAt)
	return run, err
}

func (s *Store) SaveBenchmarkResult(ctx context.Context, result model.BenchmarkResult) error {
	var raw any
	if result.RawJSON == "" {
		raw = "{}"
	} else {
		raw = result.RawJSON
	}
	_, err := s.pool.Exec(ctx, `
		INSERT INTO benchmark_results (
			run_id, algorithm, route_key, requests, allowed, throttled, errors,
			p50_millis, p95_millis, p99_millis, mean_millis, overshoot, false_throttle_rate,
			raw_json, markdown_summary
		) VALUES (
			$1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14::jsonb,$15
		)
	`, result.RunID, result.Algorithm, result.RouteKey, result.Requests, result.Allowed, result.Throttled,
		result.Errors, result.P50Millis, result.P95Millis, result.P99Millis, result.MeanMillis,
		result.Overshoot, result.FalseThrottleRate, raw, result.MarkdownSummary)
	return err
}

func (s *Store) GetLatestBenchmarkRun(ctx context.Context, runID int64) (model.BenchmarkRun, error) {
	var run model.BenchmarkRun
	err := s.pool.QueryRow(ctx, `
		SELECT id, name, tenant_id, route_prefix, concurrency, duration_seconds, created_at
		FROM benchmark_runs
		WHERE id = $1
	`, runID).Scan(&run.ID, &run.Name, &run.TenantID, &run.RoutePrefix, &run.Concurrency, &run.DurationSeconds, &run.CreatedAt)
	return run, err
}

func IsNotFound(err error) bool {
	return errors.Is(err, pgx.ErrNoRows)
}

func (s *Store) WithTx(ctx context.Context, fn func(pgx.Tx) error) error {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func FormatRuleName(prefix string, algorithm model.Algorithm) string {
	return fmt.Sprintf("%s-%s", prefix, algorithm)
}
