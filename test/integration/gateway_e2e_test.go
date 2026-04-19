//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"testing"
	"time"
)

func TestGatewayReturnsRateLimitHeaders(t *testing.T) {
	adminURL := getenv("ADMIN_URL", "http://localhost:8081")
	gatewayURL := getenv("GATEWAY_URL", "http://localhost:8080")

	rule := map[string]any{
		"name":            "integration-gcra",
		"tenant_id":       "itest",
		"route_key":       "GET:/itest",
		"algorithm":       "gcra",
		"limit":           1,
		"window_seconds":  60,
		"burst":           1,
		"segment_seconds": 30,
		"route_class":     "strict",
		"failure_mode":    "fail-closed",
		"async_topic":     "rate-limit.throttled",
		"enabled":         true,
	}
	body, _ := json.Marshal(rule)
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, adminURL+"/rules", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("create rule: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode >= 300 {
		t.Fatalf("create rule returned status %s", resp.Status)
	}

	time.Sleep(3 * time.Second)

	request, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, gatewayURL+"/itest", nil)
	request.Header.Set("X-Tenant-ID", "itest")
	request.Header.Set("X-Subject-ID", "subject-a")
	first, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("gateway first request: %v", err)
	}
	first.Body.Close()
	if first.Header.Get("X-Ratelimit-Limit") == "" {
		t.Fatalf("missing X-Ratelimit-Limit header")
	}
	if first.Header.Get("X-Ratelimit-Remaining") == "" {
		t.Fatalf("missing X-Ratelimit-Remaining header")
	}

	second, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("gateway second request: %v", err)
	}
	second.Body.Close()
	if second.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("expected 429, got %d", second.StatusCode)
	}
	if second.Header.Get("X-Ratelimit-Retry-After") == "" {
		t.Fatalf("missing X-Ratelimit-Retry-After header")
	}
}

func getenv(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
