package model

import (
	"fmt"
	"time"
)

type Algorithm string

const (
	AlgorithmFixedWindow        Algorithm = "fixed-window"
	AlgorithmSlidingWindowLog   Algorithm = "sliding-window-log"
	AlgorithmSlidingWindowCount Algorithm = "sliding-window-counter"
	AlgorithmTokenBucket        Algorithm = "token-bucket"
	AlgorithmGCRA               Algorithm = "gcra"
)

func SupportedAlgorithms() []Algorithm {
	return []Algorithm{
		AlgorithmFixedWindow,
		AlgorithmSlidingWindowLog,
		AlgorithmSlidingWindowCount,
		AlgorithmTokenBucket,
		AlgorithmGCRA,
	}
}

type RouteClass string

const (
	RouteClassStrict       RouteClass = "strict"
	RouteClassBufferedDemo RouteClass = "buffered-demo"
)

type FailureMode string

const (
	FailureModeFailOpen   FailureMode = "fail-open"
	FailureModeFailClosed FailureMode = "fail-closed"
)

type Rule struct {
	ID             int64       `json:"id"`
	Name           string      `json:"name"`
	TenantID       string      `json:"tenant_id"`
	RouteKey       string      `json:"route_key"`
	Algorithm      Algorithm   `json:"algorithm"`
	Limit          int64       `json:"limit"`
	WindowSeconds  int64       `json:"window_seconds"`
	Burst          int64       `json:"burst"`
	SegmentSeconds int64       `json:"segment_seconds"`
	RouteClass     RouteClass  `json:"route_class"`
	FailureMode    FailureMode `json:"failure_mode"`
	AsyncTopic     string      `json:"async_topic"`
	Enabled        bool        `json:"enabled"`
	Version        int64       `json:"version"`
	CreatedAt      time.Time   `json:"created_at"`
	UpdatedAt      time.Time   `json:"updated_at"`
}

type RuleUpsertRequest struct {
	Name           string      `json:"name"`
	TenantID       string      `json:"tenant_id"`
	RouteKey       string      `json:"route_key"`
	Algorithm      Algorithm   `json:"algorithm"`
	Limit          int64       `json:"limit"`
	WindowSeconds  int64       `json:"window_seconds"`
	Burst          int64       `json:"burst"`
	SegmentSeconds int64       `json:"segment_seconds"`
	RouteClass     RouteClass  `json:"route_class"`
	FailureMode    FailureMode `json:"failure_mode"`
	AsyncTopic     string      `json:"async_topic"`
	Enabled        bool        `json:"enabled"`
}

func (r *RuleUpsertRequest) Validate() error {
	if r.Name == "" {
		return fmt.Errorf("name is required")
	}
	if r.TenantID == "" {
		return fmt.Errorf("tenant_id is required")
	}
	if r.RouteKey == "" {
		return fmt.Errorf("route_key is required")
	}
	if r.Limit <= 0 {
		return fmt.Errorf("limit must be greater than zero")
	}
	if r.WindowSeconds <= 0 {
		return fmt.Errorf("window_seconds must be greater than zero")
	}
	if r.Burst <= 0 {
		r.Burst = r.Limit
	}
	if r.SegmentSeconds <= 0 {
		r.SegmentSeconds = maxInt64(1, r.WindowSeconds/2)
	}
	if r.RouteClass == "" {
		r.RouteClass = RouteClassStrict
	}
	if r.FailureMode == "" {
		r.FailureMode = FailureModeFailClosed
	}
	if r.AsyncTopic == "" {
		r.AsyncTopic = "rate-limit.throttled"
	}
	return nil
}

type Descriptor struct {
	TenantID   string     `json:"tenant_id"`
	SubjectID  string     `json:"subject_id"`
	APIKey     string     `json:"api_key"`
	ClientIP   string     `json:"client_ip"`
	RouteKey   string     `json:"route_key"`
	Method     string     `json:"method"`
	RequestID  string     `json:"request_id"`
	Cost       int64      `json:"cost"`
	RouteClass RouteClass `json:"route_class"`
	ObservedAt time.Time  `json:"observed_at"`
}

type Decision struct {
	Allowed        bool              `json:"allowed"`
	Remaining      int64             `json:"remaining"`
	Limit          int64             `json:"limit"`
	RetryAfter     time.Duration     `json:"retry_after"`
	ResetAfter     time.Duration     `json:"reset_after"`
	Algorithm      Algorithm         `json:"algorithm"`
	Reason         string            `json:"reason"`
	Headers        map[string]string `json:"headers"`
	FailureMode    FailureMode       `json:"failure_mode"`
	RouteClass     RouteClass        `json:"route_class"`
	RuleVersion    int64             `json:"rule_version"`
	RedisNowMillis int64             `json:"redis_now_millis"`
}

type RuleSnapshot struct {
	Rule
	SyncedAt time.Time `json:"synced_at"`
}

type OutboxEvent struct {
	ID        int64     `json:"id"`
	EventType string    `json:"event_type"`
	RuleID    int64     `json:"rule_id"`
	TenantID  string    `json:"tenant_id"`
	RouteKey  string    `json:"route_key"`
	CreatedAt time.Time `json:"created_at"`
}

type ThrottleEvent struct {
	EventID        string            `json:"event_id"`
	RequestID      string            `json:"request_id"`
	TenantID       string            `json:"tenant_id"`
	SubjectID      string            `json:"subject_id"`
	RouteKey       string            `json:"route_key"`
	Algorithm      Algorithm         `json:"algorithm"`
	RouteClass     RouteClass        `json:"route_class"`
	FailureMode    FailureMode       `json:"failure_mode"`
	Decision       Decision          `json:"decision"`
	ObservedAt     time.Time         `json:"observed_at"`
	RequestHeaders map[string]string `json:"request_headers"`
}

type BenchmarkRun struct {
	ID              int64     `json:"id"`
	Name            string    `json:"name"`
	TenantID        string    `json:"tenant_id"`
	RoutePrefix     string    `json:"route_prefix"`
	Concurrency     int       `json:"concurrency"`
	DurationSeconds int       `json:"duration_seconds"`
	CreatedAt       time.Time `json:"created_at"`
}

type BenchmarkResult struct {
	ID                int64     `json:"id"`
	RunID             int64     `json:"run_id"`
	Algorithm         Algorithm `json:"algorithm"`
	RouteKey          string    `json:"route_key"`
	Requests          int64     `json:"requests"`
	Allowed           int64     `json:"allowed"`
	Throttled         int64     `json:"throttled"`
	Errors            int64     `json:"errors"`
	P50Millis         float64   `json:"p50_millis"`
	P95Millis         float64   `json:"p95_millis"`
	P99Millis         float64   `json:"p99_millis"`
	MeanMillis        float64   `json:"mean_millis"`
	Overshoot         int64     `json:"overshoot"`
	FalseThrottleRate float64   `json:"false_throttle_rate"`
	RawJSON           string    `json:"raw_json"`
	MarkdownSummary   string    `json:"markdown_summary"`
	CreatedAt         time.Time `json:"created_at"`
}

func CacheKey(tenantID, routeKey string) string {
	return tenantID + "|" + routeKey
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
