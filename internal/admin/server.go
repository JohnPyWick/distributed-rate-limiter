package admin

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/wick/showcase-rate-limiter/internal/config"
	"github.com/wick/showcase-rate-limiter/internal/model"
	"github.com/wick/showcase-rate-limiter/internal/store"
	"github.com/wick/showcase-rate-limiter/pkg/httpx"
)

type Server struct {
	cfg   config.Config
	store *store.Store
}

func New(cfg config.Config, st *store.Store) *Server {
	return &Server{cfg: cfg, store: st}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"status": "ok", "service": s.cfg.ServiceName})
	})
	mux.HandleFunc("/rules", s.handleRules)
	mux.HandleFunc("/benchmarks", s.handleBenchmarks)
	mux.HandleFunc("/benchmarks/", s.handleBenchmarkResults)
	return otelhttp.NewHandler(mux, s.cfg.ServiceName)
}

func (s *Server) handleRules(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		rules, err := s.store.ListRules(r.Context())
		if err != nil {
			httpx.WriteError(w, http.StatusInternalServerError, err.Error())
			return
		}
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"rules": rules})
	case http.MethodPost:
		var req model.RuleUpsertRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			httpx.WriteError(w, http.StatusBadRequest, "invalid JSON body")
			return
		}
		rule, err := s.store.CreateRule(r.Context(), req)
		if err != nil {
			httpx.WriteError(w, http.StatusBadRequest, err.Error())
			return
		}
		httpx.WriteJSON(w, http.StatusCreated, rule)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (s *Server) handleBenchmarks(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	var run model.BenchmarkRun
	if err := json.NewDecoder(r.Body).Decode(&run); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	created, err := s.store.CreateBenchmarkRun(r.Context(), run)
	if err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}
	httpx.WriteJSON(w, http.StatusCreated, created)
}

func (s *Server) handleBenchmarkResults(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	path := strings.TrimPrefix(r.URL.Path, "/benchmarks/")
	parts := strings.Split(strings.Trim(path, "/"), "/")
	if len(parts) != 2 || parts[1] != "results" {
		http.NotFound(w, r)
		return
	}

	runID, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "invalid benchmark run ID")
		return
	}

	var result model.BenchmarkResult
	if err := json.NewDecoder(r.Body).Decode(&result); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	result.RunID = runID
	if err := s.store.SaveBenchmarkResult(r.Context(), result); err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}
	httpx.WriteJSON(w, http.StatusCreated, map[string]any{"status": "saved"})
}
