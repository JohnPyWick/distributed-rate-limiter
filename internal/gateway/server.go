package gateway

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/wick/showcase-rate-limiter/internal/config"
	"github.com/wick/showcase-rate-limiter/internal/kafka"
	"github.com/wick/showcase-rate-limiter/internal/limiter"
	"github.com/wick/showcase-rate-limiter/internal/metrics"
	"github.com/wick/showcase-rate-limiter/internal/model"
	"github.com/wick/showcase-rate-limiter/internal/redisstore"
	"github.com/wick/showcase-rate-limiter/pkg/cache"
	"github.com/wick/showcase-rate-limiter/pkg/httpx"
)

type Server struct {
	cfg        config.Config
	cache      *cache.TTLCache[string, model.RuleSnapshot]
	redisStore *redisstore.Store
	limiter    *limiter.Client
	producer   *kafka.Producer
	metrics    *metrics.Registry
	proxy      *httputil.ReverseProxy
	logger     *log.Logger
}

func New(cfg config.Config, redisStore *redisstore.Store, limiterClient *limiter.Client, producer *kafka.Producer, registry *metrics.Registry, logger *log.Logger) (*Server, error) {
	target, err := url.Parse(cfg.UpstreamURL)
	if err != nil {
		return nil, err
	}

	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		httpx.WriteError(w, http.StatusBadGateway, "upstream unavailable")
	}

	return &Server{
		cfg:        cfg,
		cache:      cache.NewTTL[string, model.RuleSnapshot](),
		redisStore: redisStore,
		limiter:    limiterClient,
		producer:   producer,
		metrics:    registry,
		proxy:      proxy,
		logger:     logger,
	}, nil
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"status": "ok", "service": s.cfg.ServiceName})
	})
	mux.Handle("/", http.HandlerFunc(s.handleProxy))
	return otelhttp.NewHandler(mux, s.cfg.ServiceName)
}

func (s *Server) handleProxy(w http.ResponseWriter, r *http.Request) {
	recorder := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
	start := time.Now()

	routeKey := r.Method + ":" + r.URL.Path
	tenantID := headerOrDefault(r, "X-Tenant-ID", "default")
	client := clientIP(r)

	snapshot, err := s.loadRule(r.Context(), tenantID, routeKey)
	if err != nil && !errors.Is(err, redis.Nil) {
		s.logger.Printf("rule lookup failed: tenant=%s route=%s err=%v", tenantID, routeKey, err)
	}

	if snapshot != nil && snapshot.Enabled {
		descriptor := buildDescriptor(r, tenantID, routeKey, snapshot.RouteClass, client)

		decisionStart := time.Now()
		decision, decErr := s.limiter.Check(r.Context(), *snapshot, descriptor)
		if s.metrics != nil {
			s.metrics.DecisionSeconds.WithLabelValues(string(snapshot.Algorithm)).Observe(time.Since(decisionStart).Seconds())
		}

		if decErr != nil {
			if snapshot.FailureMode == model.FailureModeFailClosed {
				httpx.WriteError(recorder, http.StatusTooManyRequests, "rate limiter unavailable")
				s.observeRequest(routeKey, recorder.status, start)
				return
			}
			s.logger.Printf("fail-open limiter error: tenant=%s route=%s err=%v", tenantID, routeKey, decErr)
		} else {
			for key, value := range decision.Headers {
				if value == "" {
					continue
				}
				recorder.Header().Set(key, value)
			}
			resultLabel := "allow"
			if !decision.Allowed {
				resultLabel = "deny"
			}
			if s.metrics != nil {
				s.metrics.Decisions.WithLabelValues(string(snapshot.Algorithm), resultLabel, routeKey).Inc()
			}

			if !decision.Allowed {
				if snapshot.RouteClass == model.RouteClassBufferedDemo && s.producer != nil {
					event := buildThrottleEvent(r, descriptor, routeKey, *snapshot, decision)
					if err := s.producer.PublishJSON(r.Context(), snapshot.AsyncTopic, descriptor.RequestID, event); err != nil {
						s.logger.Printf("failed to publish throttle event: %v", err)
					}
				}

				httpx.WriteJSON(recorder, http.StatusTooManyRequests, map[string]any{
					"error":       "too many requests",
					"route":       routeKey,
					"algorithm":   snapshot.Algorithm,
					"retry_after": decision.Headers["X-Ratelimit-Retry-After"],
				})
				s.observeRequest(routeKey, recorder.status, start)
				return
			}
		}
	}

	s.proxy.ServeHTTP(recorder, r)
	s.observeRequest(routeKey, recorder.status, start)
}

func (s *Server) loadRule(ctx context.Context, tenantID, routeKey string) (*model.RuleSnapshot, error) {
	key := model.CacheKey(tenantID, routeKey)
	if cached, ok := s.cache.Get(key); ok {
		if s.metrics != nil {
			s.metrics.CacheLookups.WithLabelValues("hit").Inc()
		}
		return &cached, nil
	}
	if s.metrics != nil {
		s.metrics.CacheLookups.WithLabelValues("miss").Inc()
	}

	snapshot, err := s.redisStore.GetRuleSnapshot(ctx, tenantID, routeKey)
	if err != nil {
		return nil, err
	}
	s.cache.Set(key, snapshot, s.cfg.RuleCacheTTL)
	return &snapshot, nil
}

func (s *Server) observeRequest(routeKey string, status int, start time.Time) {
	if s.metrics == nil {
		return
	}
	s.metrics.HTTPRequests.WithLabelValues(s.cfg.ServiceName, routeKey, strconv.Itoa(status)).Inc()
	s.metrics.HTTPRequestSeconds.WithLabelValues(s.cfg.ServiceName, routeKey).Observe(time.Since(start).Seconds())
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(status int) {
	r.status = status
	r.ResponseWriter.WriteHeader(status)
}

func headerOrDefault(r *http.Request, key, fallback string) string {
	if value := strings.TrimSpace(r.Header.Get(key)); value != "" {
		return value
	}
	return fallback
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}

func clientIP(r *http.Request) string {
	if forwarded := strings.TrimSpace(strings.Split(r.Header.Get("X-Forwarded-For"), ",")[0]); forwarded != "" {
		return forwarded
	}
	host, _, err := net.SplitHostPort(strings.TrimSpace(r.RemoteAddr))
	if err == nil {
		return host
	}
	return r.RemoteAddr
}

func Shutdown(ctx context.Context, srv *http.Server) error {
	return srv.Shutdown(ctx)
}

func buildDescriptor(r *http.Request, tenantID, routeKey string, routeClass model.RouteClass, client string) model.Descriptor {
	return model.Descriptor{
		TenantID:   tenantID,
		SubjectID:  firstNonEmpty(r.Header.Get("X-Subject-ID"), r.Header.Get("X-API-Key"), client),
		APIKey:     r.Header.Get("X-API-Key"),
		ClientIP:   client,
		RouteKey:   routeKey,
		Method:     r.Method,
		RequestID:  firstNonEmpty(r.Header.Get("X-Request-ID"), uuid.NewString()),
		Cost:       1,
		RouteClass: routeClass,
		ObservedAt: time.Now().UTC(),
	}
}

func buildThrottleEvent(r *http.Request, descriptor model.Descriptor, routeKey string, snapshot model.RuleSnapshot, decision model.Decision) model.ThrottleEvent {
	return model.ThrottleEvent{
		EventID:     uuid.NewString(),
		RequestID:   descriptor.RequestID,
		TenantID:    descriptor.TenantID,
		SubjectID:   descriptor.SubjectID,
		RouteKey:    routeKey,
		Algorithm:   snapshot.Algorithm,
		RouteClass:  snapshot.RouteClass,
		FailureMode: snapshot.FailureMode,
		Decision:    decision,
		ObservedAt:  time.Now().UTC(),
		RequestHeaders: map[string]string{
			"User-Agent":   r.UserAgent(),
			"X-Tenant-ID":  descriptor.TenantID,
			"X-Subject-ID": descriptor.SubjectID,
		},
	}
}
