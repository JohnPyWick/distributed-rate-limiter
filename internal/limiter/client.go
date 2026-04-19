package limiter

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/wick/showcase-rate-limiter/internal/metrics"
	"github.com/wick/showcase-rate-limiter/internal/model"
	"github.com/wick/showcase-rate-limiter/internal/redisstore"
)

type Client struct {
	redis   redis.UniversalClient
	prefix  string
	secret  []byte
	metrics *metrics.Registry
	scripts map[model.Algorithm]*redis.Script
}

func New(redisClient redis.UniversalClient, prefix, secret string, registry *metrics.Registry) *Client {
	return &Client{
		redis:   redisClient,
		prefix:  prefix,
		secret:  []byte(secret),
		metrics: registry,
		scripts: map[model.Algorithm]*redis.Script{
			model.AlgorithmFixedWindow:        redis.NewScript(fixedWindowLua),
			model.AlgorithmSlidingWindowLog:   redis.NewScript(slidingWindowLogLua),
			model.AlgorithmSlidingWindowCount: redis.NewScript(slidingWindowCounterLua),
			model.AlgorithmTokenBucket:        redis.NewScript(tokenBucketLua),
			model.AlgorithmGCRA:               redis.NewScript(gcraLua),
		},
	}
}

func (c *Client) Check(ctx context.Context, rule model.RuleSnapshot, descriptor model.Descriptor) (model.Decision, error) {
	script, ok := c.scripts[rule.Algorithm]
	if !ok {
		return model.Decision{}, fmt.Errorf("unsupported algorithm %s", rule.Algorithm)
	}

	subject := descriptor.SubjectID
	if subject == "" {
		subject = descriptor.ClientIP
	}
	if subject == "" {
		subject = "anonymous"
	}

	requestID := descriptor.RequestID
	if requestID == "" {
		requestID = uuid.NewString()
	}

	if descriptor.Cost <= 0 {
		descriptor.Cost = 1
	}

	key := redisstore.CounterBaseKey(c.prefix, rule.TenantID, rule.Algorithm, c.subjectHash(subject), rule.RouteKey)
	args := []any{
		rule.Limit,
		rule.WindowSeconds * 1000,
		rule.Burst,
		rule.SegmentSeconds * 1000,
		descriptor.Cost,
		requestID,
	}

	start := time.Now()
	result, err := script.Run(ctx, c.redis, []string{key}, args...).Result()
	if c.metrics != nil {
		c.metrics.RedisSeconds.WithLabelValues("evalsha").Observe(time.Since(start).Seconds())
	}
	if err != nil {
		return model.Decision{}, err
	}

	values, ok := result.([]any)
	if !ok {
		return model.Decision{}, errors.New("unexpected script response type")
	}
	if len(values) < 6 {
		return model.Decision{}, fmt.Errorf("unexpected script response length %d", len(values))
	}

	decision := model.Decision{
		Allowed:        toInt64(values[0]) == 1,
		Remaining:      max(0, toInt64(values[1])),
		Limit:          toInt64(values[2]),
		RetryAfter:     time.Duration(max(0, toInt64(values[3]))) * time.Millisecond,
		ResetAfter:     time.Duration(max(0, toInt64(values[4]))) * time.Millisecond,
		Algorithm:      rule.Algorithm,
		FailureMode:    rule.FailureMode,
		RouteClass:     rule.RouteClass,
		RuleVersion:    rule.Version,
		RedisNowMillis: toInt64(values[5]),
		Headers: map[string]string{
			"X-Ratelimit-Limit":     fmt.Sprintf("%d", rule.Limit),
			"X-Ratelimit-Remaining": fmt.Sprintf("%d", max(0, toInt64(values[1]))),
		},
	}
	if decision.Allowed {
		decision.Reason = "allow"
	} else {
		decision.Reason = "throttled"
		retrySeconds := secondsCeil(decision.RetryAfter)
		decision.Headers["X-Ratelimit-Retry-After"] = fmt.Sprintf("%d", retrySeconds)
		decision.Headers["Retry-After"] = fmt.Sprintf("%d", retrySeconds)
	}
	return decision, nil
}

func (c *Client) subjectHash(subject string) string {
	mac := hmac.New(sha256.New, c.secret)
	_, _ = mac.Write([]byte(strings.TrimSpace(subject)))
	return hex.EncodeToString(mac.Sum(nil))[:24]
}

func toInt64(value any) int64 {
	switch typed := value.(type) {
	case int64:
		return typed
	case int:
		return int64(typed)
	case float64:
		return int64(typed)
	case string:
		var parsed int64
		fmt.Sscan(typed, &parsed)
		return parsed
	default:
		return 0
	}
}

func max(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func secondsCeil(duration time.Duration) int64 {
	if duration <= 0 {
		return 0
	}
	return int64(math.Ceil(duration.Seconds()))
}
