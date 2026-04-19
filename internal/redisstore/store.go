package redisstore

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/wick/showcase-rate-limiter/internal/model"
)

type Store struct {
	client redis.UniversalClient
	prefix string
}

func New(client redis.UniversalClient, prefix string) *Store {
	return &Store{
		client: client,
		prefix: prefix,
	}
}

func (s *Store) GetRuleSnapshot(ctx context.Context, tenantID, routeKey string) (model.RuleSnapshot, error) {
	payload, err := s.client.Get(ctx, s.ruleKey(tenantID, routeKey)).Result()
	if err != nil {
		return model.RuleSnapshot{}, err
	}

	var snapshot model.RuleSnapshot
	if err := json.Unmarshal([]byte(payload), &snapshot); err != nil {
		return model.RuleSnapshot{}, err
	}
	return snapshot, nil
}

func (s *Store) SetRuleSnapshot(ctx context.Context, snapshot model.RuleSnapshot) error {
	payload, err := json.Marshal(snapshot)
	if err != nil {
		return err
	}

	pipe := s.client.TxPipeline()
	pipe.Set(ctx, s.ruleKey(snapshot.TenantID, snapshot.RouteKey), payload, 0)
	pipe.Set(ctx, s.versionKey(snapshot.TenantID, snapshot.RouteKey), snapshot.Version, 0)
	pipe.SAdd(ctx, s.ruleIndexKey(), s.ruleKey(snapshot.TenantID, snapshot.RouteKey))
	_, err = pipe.Exec(ctx)
	return err
}

func (s *Store) DeleteRuleSnapshot(ctx context.Context, tenantID, routeKey string) error {
	pipe := s.client.TxPipeline()
	pipe.Del(ctx, s.ruleKey(tenantID, routeKey))
	pipe.Del(ctx, s.versionKey(tenantID, routeKey))
	pipe.SRem(ctx, s.ruleIndexKey(), s.ruleKey(tenantID, routeKey))
	_, err := pipe.Exec(ctx)
	return err
}

func (s *Store) SetActiveVersion(ctx context.Context, tenantID, routeKey string, version int64) error {
	return s.client.Set(ctx, s.versionKey(tenantID, routeKey), version, 0).Err()
}

func (s *Store) GetActiveVersion(ctx context.Context, tenantID, routeKey string) (int64, error) {
	return s.client.Get(ctx, s.versionKey(tenantID, routeKey)).Int64()
}

func (s *Store) PublishInvalidation(ctx context.Context, tenantID, routeKey string, version int64) error {
	payload := map[string]any{
		"tenant_id":  tenantID,
		"route_key":  routeKey,
		"version":    version,
		"emitted_at": time.Now().UTC(),
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return s.client.Publish(ctx, s.pubsubChannel(), encoded).Err()
}

func (s *Store) RuleConfigCacheKey(tenantID, routeKey string) string {
	return s.ruleKey(tenantID, routeKey)
}

func CounterBaseKey(prefix, tenantID string, algorithm model.Algorithm, subjectHash, routeKey string) string {
	return fmt.Sprintf("%s:rl:{%s}:%s:%s:%s", prefix, tenantID, algorithm, subjectHash, encode(routeKey))
}

func (s *Store) ruleKey(tenantID, routeKey string) string {
	return fmt.Sprintf("%s:rlcfg:{%s}:%s", s.prefix, tenantID, encode(routeKey))
}

func (s *Store) versionKey(tenantID, routeKey string) string {
	return fmt.Sprintf("%s:rlcfg-version:{%s}:%s", s.prefix, tenantID, encode(routeKey))
}

func (s *Store) ruleIndexKey() string {
	return s.prefix + ":rlcfg-index"
}

func (s *Store) pubsubChannel() string {
	return s.prefix + ":rlcfg-events"
}

func encode(value string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(value))
}
