package config

import (
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	ServiceName       string
	HTTPAddr          string
	MetricsAddr       string
	UpstreamURL       string
	RedisAddr         string
	RedisPassword     string
	RedisDB           int
	RedisPrefix       string
	RedisHMACSecret   string
	PostgresURL       string
	KafkaBrokers      []string
	TopicThrottled    string
	TopicAudit        string
	TopicRuleSync     string
	TopicDLQ          string
	RuleCacheTTL      time.Duration
	RulePollInterval  time.Duration
	ReconcileInterval time.Duration
	BenchOutputDir    string
	TraceStdout       bool
}

func Load(service string) Config {
	return Config{
		ServiceName:       service,
		HTTPAddr:          getenv("HTTP_ADDR", ":8080"),
		MetricsAddr:       getenv("METRICS_ADDR", ""),
		UpstreamURL:       getenv("UPSTREAM_URL", "http://mock-upstream:8082"),
		RedisAddr:         getenv("REDIS_ADDR", "redis:6379"),
		RedisPassword:     os.Getenv("REDIS_PASSWORD"),
		RedisDB:           getenvInt("REDIS_DB", 0),
		RedisPrefix:       getenv("REDIS_PREFIX", "showcase"),
		RedisHMACSecret:   getenv("REDIS_HMAC_SECRET", "showcase-secret"),
		PostgresURL:       getenv("POSTGRES_URL", "postgres://postgres:postgres@postgres:5432/ratelimit?sslmode=disable"),
		KafkaBrokers:      getenvList("KAFKA_BROKERS", []string{"kafka:9092"}),
		TopicThrottled:    getenv("TOPIC_THROTTLED", "rate-limit.throttled"),
		TopicAudit:        getenv("TOPIC_AUDIT", "rate-limit.audit"),
		TopicRuleSync:     getenv("TOPIC_RULE_SYNC", "rate-limit.rule-sync"),
		TopicDLQ:          getenv("TOPIC_DLQ", "rate-limit.dlq"),
		RuleCacheTTL:      getenvDuration("RULE_CACHE_TTL", 5*time.Second),
		RulePollInterval:  getenvDuration("RULE_POLL_INTERVAL", 2*time.Second),
		ReconcileInterval: getenvDuration("RECONCILE_INTERVAL", 30*time.Second),
		BenchOutputDir:    getenv("BENCH_OUTPUT_DIR", "reports"),
		TraceStdout:       getenvBool("TRACE_STDOUT", true),
	}
}

func getenv(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func getenvInt(key string, fallback int) int {
	if value := os.Getenv(key); value != "" {
		parsed, err := strconv.Atoi(value)
		if err == nil {
			return parsed
		}
	}
	return fallback
}

func getenvBool(key string, fallback bool) bool {
	if value := os.Getenv(key); value != "" {
		parsed, err := strconv.ParseBool(value)
		if err == nil {
			return parsed
		}
	}
	return fallback
}

func getenvDuration(key string, fallback time.Duration) time.Duration {
	if value := os.Getenv(key); value != "" {
		parsed, err := time.ParseDuration(value)
		if err == nil {
			return parsed
		}
	}
	return fallback
}

func getenvList(key string, fallback []string) []string {
	if value := os.Getenv(key); value != "" {
		parts := strings.Split(value, ",")
		out := make([]string, 0, len(parts))
		for _, part := range parts {
			trimmed := strings.TrimSpace(part)
			if trimmed != "" {
				out = append(out, trimmed)
			}
		}
		if len(out) > 0 {
			return out
		}
	}
	return fallback
}
