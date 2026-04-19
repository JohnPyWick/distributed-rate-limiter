package metrics

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Registry struct {
	HTTPRequests       *prometheus.CounterVec
	HTTPRequestSeconds *prometheus.HistogramVec
	Decisions          *prometheus.CounterVec
	DecisionSeconds    *prometheus.HistogramVec
	RedisSeconds       *prometheus.HistogramVec
	CacheLookups       *prometheus.CounterVec
	KafkaPublishes     *prometheus.CounterVec
	WorkerRuns         *prometheus.CounterVec
	WorkerSeconds      *prometheus.HistogramVec
	VersionDrift       *prometheus.GaugeVec
	QueueLag           *prometheus.GaugeVec
	BenchSeconds       *prometheus.HistogramVec
}

func New() *Registry {
	return newWithRegisterer(prometheus.DefaultRegisterer)
}

func newWithRegisterer(reg prometheus.Registerer) *Registry {
	factory := promauto.With(reg)
	return &Registry{
		HTTPRequests: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_http_requests_total",
			Help: "Total HTTP requests handled by the service.",
		}, []string{"service", "route", "status"}),
		HTTPRequestSeconds: factory.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "gateway_http_request_duration_seconds",
			Help:    "HTTP request latency in seconds.",
			Buckets: prometheus.DefBuckets,
		}, []string{"service", "route"}),
		Decisions: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_rate_limit_decisions_total",
			Help: "Total number of rate-limit decisions.",
		}, []string{"algorithm", "decision", "route"}),
		DecisionSeconds: factory.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "gateway_rate_limit_decision_duration_seconds",
			Help:    "Latency of a rate-limit decision.",
			Buckets: prometheus.DefBuckets,
		}, []string{"algorithm"}),
		RedisSeconds: factory.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "gateway_redis_roundtrip_seconds",
			Help:    "Redis operation latency.",
			Buckets: prometheus.DefBuckets,
		}, []string{"operation"}),
		CacheLookups: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_rule_cache_lookups_total",
			Help: "Rule cache hits and misses.",
		}, []string{"result"}),
		KafkaPublishes: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_kafka_publishes_total",
			Help: "Kafka publish attempts grouped by topic and status.",
		}, []string{"topic", "status"}),
		WorkerRuns: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "rate_limit_worker_runs_total",
			Help: "Worker execution counters grouped by worker and outcome.",
		}, []string{"worker", "status"}),
		WorkerSeconds: factory.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "rate_limit_worker_duration_seconds",
			Help:    "Worker execution latency.",
			Buckets: prometheus.DefBuckets,
		}, []string{"worker"}),
		VersionDrift: factory.NewGaugeVec(prometheus.GaugeOpts{
			Name: "rate_limit_rule_version_drift",
			Help: "Difference between expected and active rule versions.",
		}, []string{"tenant", "route"}),
		QueueLag: factory.NewGaugeVec(prometheus.GaugeOpts{
			Name: "rate_limit_queue_lag",
			Help: "Observed queue lag by topic and consumer group.",
		}, []string{"topic", "group"}),
		BenchSeconds: factory.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "rate_limit_benchmark_request_duration_seconds",
			Help:    "Benchmark request latency grouped by algorithm.",
			Buckets: prometheus.DefBuckets,
		}, []string{"algorithm"}),
	}
}

func Handler() http.Handler {
	return promhttp.Handler()
}

func ObserveDuration(hist *prometheus.HistogramVec, start time.Time, labels ...string) {
	hist.WithLabelValues(labels...).Observe(time.Since(start).Seconds())
}
