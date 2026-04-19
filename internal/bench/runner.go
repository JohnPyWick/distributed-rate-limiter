package bench

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wick/showcase-rate-limiter/internal/model"
)

const (
	benchmarkRunName = "algorithm-comparison"
	summaryHeader    = "| Algorithm | Requests | Allowed | Throttled | P95 ms | P99 ms | Mean ms |\n|---|---:|---:|---:|---:|---:|---:|\n"
)

type Options struct {
	AdminURL      string
	GatewayURL    string
	TenantID      string
	RoutePrefix   string
	Algorithms    []model.Algorithm
	Concurrency   int
	Duration      time.Duration
	Limit         int64
	WindowSeconds int64
	Burst         int64
	ReportDir     string
	RouteClass    model.RouteClass
	FailureMode   model.FailureMode
	AsyncTopic    string
	SubjectID     string
}

type Runner struct {
	client *http.Client
}

func New() *Runner {
	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		MaxIdleConns:          512,
		MaxIdleConnsPerHost:   256,
		MaxConnsPerHost:       256,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}

	return &Runner{
		client: &http.Client{
			Timeout:   5 * time.Second,
			Transport: transport,
		},
	}
}

func (r *Runner) Run(ctx context.Context, opts Options) ([]model.BenchmarkResult, error) {
	opts.AdminURL = normalizeLoopbackURL(opts.AdminURL)
	opts.GatewayURL = normalizeLoopbackURL(opts.GatewayURL)

	run, err := r.createRun(ctx, opts)
	if err != nil {
		return nil, err
	}

	results := make([]model.BenchmarkResult, 0, len(opts.Algorithms))
	for _, algorithm := range opts.Algorithms {
		routeKey := buildRouteKey(opts.RoutePrefix, algorithm)
		if err := r.createRule(ctx, opts, algorithm, routeKey); err != nil {
			return nil, err
		}
		time.Sleep(3 * time.Second)

		result, err := r.loadRoute(ctx, opts, run.ID, algorithm, routeKey)
		if err != nil {
			return nil, err
		}
		results = append(results, result)
		if err := r.saveResult(ctx, opts.AdminURL, run.ID, result); err != nil {
			return nil, err
		}
	}
	return results, nil
}

func (r *Runner) createRun(ctx context.Context, opts Options) (model.BenchmarkRun, error) {
	payload := model.BenchmarkRun{
		Name:            benchmarkRunName,
		TenantID:        opts.TenantID,
		RoutePrefix:     opts.RoutePrefix,
		Concurrency:     opts.Concurrency,
		DurationSeconds: int(opts.Duration.Seconds()),
	}
	body, _ := json.Marshal(payload)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, adminEndpoint(opts.AdminURL, "/benchmarks"), bytes.NewReader(body))
	if err != nil {
		return model.BenchmarkRun{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := r.client.Do(req)
	if err != nil {
		return model.BenchmarkRun{}, err
	}
	defer resp.Body.Close()
	var run model.BenchmarkRun
	if err := json.NewDecoder(resp.Body).Decode(&run); err != nil {
		return model.BenchmarkRun{}, err
	}
	return run, nil
}

func (r *Runner) createRule(ctx context.Context, opts Options, algorithm model.Algorithm, routeKey string) error {
	body, _ := json.Marshal(model.RuleUpsertRequest{
		Name:           fmt.Sprintf("bench-%s", algorithm),
		TenantID:       opts.TenantID,
		RouteKey:       routeKey,
		Algorithm:      algorithm,
		Limit:          opts.Limit,
		WindowSeconds:  opts.WindowSeconds,
		Burst:          opts.Burst,
		SegmentSeconds: max(1, opts.WindowSeconds/2),
		RouteClass:     opts.RouteClass,
		FailureMode:    opts.FailureMode,
		AsyncTopic:     opts.AsyncTopic,
		Enabled:        true,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, adminEndpoint(opts.AdminURL, "/rules"), bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := r.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("rule creation failed: %s", resp.Status)
	}
	return nil
}

func (r *Runner) loadRoute(ctx context.Context, opts Options, runID int64, algorithm model.Algorithm, routeKey string) (model.BenchmarkResult, error) {
	var total int64
	var allowed int64
	var throttled int64
	var failures int64

	latencies := make([]float64, 0, 1024)
	latMu := sync.Mutex{}
	deadline := time.Now().Add(opts.Duration)
	fullURL := gatewayURLForRouteKey(opts.GatewayURL, routeKey)

	var wg sync.WaitGroup
	for workerID := 0; workerID < opts.Concurrency; workerID++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Now().Before(deadline) {
				req, err := newGatewayRequest(ctx, fullURL, opts.TenantID, opts.SubjectID)
				if err != nil {
					atomic.AddInt64(&failures, 1)
					return
				}

				start := time.Now()
				resp, err := r.client.Do(req)
				elapsed := float64(time.Since(start).Milliseconds())
				if err != nil {
					atomic.AddInt64(&failures, 1)
					continue
				}
				drainAndClose(resp)

				atomic.AddInt64(&total, 1)
				recordStatus(resp.StatusCode, &allowed, &throttled, &failures)

				latMu.Lock()
				latencies = append(latencies, elapsed)
				latMu.Unlock()
			}
		}()
	}
	wg.Wait()

	sort.Float64s(latencies)
	p50 := percentile(latencies, 0.50)
	p95 := percentile(latencies, 0.95)
	p99 := percentile(latencies, 0.99)
	mean := average(latencies)

	expectedMax := int64(math.Ceil((float64(opts.Duration) / float64(time.Duration(opts.WindowSeconds)*time.Second)) * float64(opts.Limit)))
	expectedMax += opts.Burst
	overshoot := allowed - expectedMax
	if overshoot < 0 {
		overshoot = 0
	}
	falseThrottleRate := 0.0
	if total > 0 {
		falseThrottleRate = float64(throttled) / float64(total)
	}

	result := model.BenchmarkResult{
		RunID:             runID,
		Algorithm:         algorithm,
		RouteKey:          routeKey,
		Requests:          total,
		Allowed:           allowed,
		Throttled:         throttled,
		Errors:            failures,
		P50Millis:         p50,
		P95Millis:         p95,
		P99Millis:         p99,
		MeanMillis:        mean,
		Overshoot:         overshoot,
		FalseThrottleRate: falseThrottleRate,
	}
	rawBytes, _ := json.MarshalIndent(result, "", "  ")
	result.RawJSON = string(rawBytes)
	result.MarkdownSummary = fmt.Sprintf("| %s | %d | %d | %d | %.2f | %.2f | %.2f |",
		algorithm, total, allowed, throttled, p95, p99, mean)

	if err := writeReports(opts.ReportDir, algorithm, rawBytes, result.MarkdownSummary); err != nil {
		return model.BenchmarkResult{}, err
	}

	return result, nil
}

func (r *Runner) saveResult(ctx context.Context, adminURL string, runID int64, result model.BenchmarkResult) error {
	body, _ := json.Marshal(result)
	url := adminEndpoint(adminURL, fmt.Sprintf("/benchmarks/%d/results", runID))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := r.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("saving benchmark result failed: %s", resp.Status)
	}
	return nil
}

func percentile(values []float64, q float64) float64 {
	if len(values) == 0 {
		return 0
	}
	index := int(math.Ceil(float64(len(values))*q)) - 1
	if index < 0 {
		index = 0
	}
	if index >= len(values) {
		index = len(values) - 1
	}
	return values[index]
}

func average(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	total := 0.0
	for _, value := range values {
		total += value
	}
	return total / float64(len(values))
}

func max(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func adminEndpoint(baseURL, path string) string {
	return strings.TrimSuffix(baseURL, "/") + path
}

func buildRouteKey(routePrefix string, algorithm model.Algorithm) string {
	return "GET:" + strings.TrimSuffix(routePrefix, "/") + "/" + string(algorithm)
}

func gatewayURLForRouteKey(gatewayURL, routeKey string) string {
	path := strings.TrimPrefix(strings.TrimPrefix(routeKey, "GET:"), "/")
	return strings.TrimSuffix(gatewayURL, "/") + "/" + path
}

func newGatewayRequest(ctx context.Context, fullURL, tenantID, subjectID string) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fullURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("X-Tenant-ID", tenantID)
	req.Header.Set("X-Subject-ID", subjectID)
	return req, nil
}

func recordStatus(statusCode int, allowed, throttled, failures *int64) {
	switch statusCode {
	case http.StatusTooManyRequests:
		atomic.AddInt64(throttled, 1)
	case http.StatusOK, http.StatusAccepted:
		atomic.AddInt64(allowed, 1)
	default:
		atomic.AddInt64(failures, 1)
	}
}

func writeReports(reportDir string, algorithm model.Algorithm, rawBytes []byte, markdownSummary string) error {
	if err := os.MkdirAll(reportDir, 0o755); err != nil {
		return err
	}

	jsonPath := filepath.Join(reportDir, fmt.Sprintf("%s.json", algorithm))
	if err := os.WriteFile(jsonPath, rawBytes, 0o644); err != nil {
		return err
	}

	mdPath := filepath.Join(reportDir, "summary.md")
	mdLine := markdownSummary + "\n"
	if _, err := os.Stat(mdPath); os.IsNotExist(err) {
		return os.WriteFile(mdPath, []byte(summaryHeader+mdLine), 0o644)
	}

	file, err := os.OpenFile(mdPath, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer file.Close()

	_, err = file.WriteString(mdLine)
	return err
}

func normalizeLoopbackURL(raw string) string {
	parsed, err := url.Parse(raw)
	if err != nil || parsed == nil {
		return raw
	}

	host := parsed.Hostname()
	if host != "localhost" && host != "::1" {
		return raw
	}

	port := parsed.Port()
	if port == "" {
		parsed.Host = "127.0.0.1"
	} else {
		parsed.Host = net.JoinHostPort("127.0.0.1", port)
	}
	return parsed.String()
}

func drainAndClose(resp *http.Response) {
	if resp == nil || resp.Body == nil {
		return
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
}
