package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"github.com/Anandharajan0/customer-sync-engine/internal/connectors"
	"github.com/Anandharajan0/customer-sync-engine/internal/ingestion"
	"github.com/Anandharajan0/customer-sync-engine/internal/observability"
	"github.com/Anandharajan0/customer-sync-engine/internal/tenant"
)

// ServerConfig configures the Syncit HTTP gateway handler.
type ServerConfig struct {
	Pool              *pgxpool.Pool
	Ingestor          *ingestion.Service
	RiverClient       *river.Client[pgx.Tx]
	Logger            *slog.Logger
	Metrics           *observability.Metrics
	PprofEnabled      bool
	DevMockWebhook    bool
	WebhookSecret     string
	WorkflowTargetURL string
	CORSOrigins       []string
}

type handlerEnv struct {
	cfg ServerConfig
}

// NewHandler builds the HTTP router for health checks, event ingestion, webhooks, control center APIs, and diagnostics.
func NewHandler(cfg ServerConfig) http.Handler {
	if cfg.Metrics == nil {
		cfg.Metrics = observability.NewMetrics()
	}
	mux := http.NewServeMux()
	env := &handlerEnv{cfg: cfg}

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})

	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		pingCtx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := cfg.Pool.Ping(pingCtx); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "unready", "error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
	})

	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		cfg.Metrics.WritePrometheus(w, cfg.Pool)
	})

	mux.HandleFunc("POST /v1/events", handleIngestEvent(cfg))
	mux.HandleFunc("POST /v1/webhooks/{source}", handleIngestWebhook(cfg))

	// Control Center & Time-Travel APIs
	mux.HandleFunc("GET /v1/control/overview", env.handleControlOverview)
	mux.HandleFunc("GET /v1/control/events", env.handleControlEvents)
	mux.HandleFunc("GET /v1/control/anomalies", env.handleControlAnomalies)
	mux.HandleFunc("GET /v1/control/customers", env.handleControlCustomers)
	mux.HandleFunc("GET /v1/control/customers/{id}/timeline", env.handleCustomerTimeline)
	mux.HandleFunc("GET /v1/control/generations", env.handleControlGenerations)
	mux.HandleFunc("POST /v1/control/replay", env.handleControlReplay)
	mux.HandleFunc("POST /v1/control/generations/{id}/promote", env.handlePromoteGeneration)
	mux.HandleFunc("GET /v1/control/rules", env.handleControlRules)
	mux.HandleFunc("POST /v1/control/rules", env.handleCreateRule)
	mux.HandleFunc("PATCH /v1/control/rules/{id}", env.handleUpdateRule)
	mux.HandleFunc("GET /v1/control/workflows", env.handleControlWorkflows)
	mux.HandleFunc("POST /v1/control/workflows/{id}/approve", env.handleApproveWorkflow)
	mux.HandleFunc("POST /v1/control/lab/run", env.handleFailureLabRun)

	if cfg.DevMockWebhook {
		mux.HandleFunc("POST /v1/dev/mock-webhook", handleDevMockWebhook(cfg))
	}

	if cfg.PprofEnabled {
		mux.HandleFunc("GET /debug/pprof/", env.requireAuth(pprof.Index))
		mux.HandleFunc("GET /debug/pprof/cmdline", env.requireAuth(pprof.Cmdline))
		mux.HandleFunc("GET /debug/pprof/profile", env.requireAuth(pprof.Profile))
		mux.HandleFunc("GET /debug/pprof/symbol", env.requireAuth(pprof.Symbol))
		mux.HandleFunc("GET /debug/pprof/trace", env.requireAuth(pprof.Trace))
	}

	return corsMiddleware(cfg.CORSOrigins, metricsMiddleware(cfg.Metrics, mux))
}

func handleIngestEvent(cfg ServerConfig) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		tenantID, traceID, ok := authenticateAndTrace(w, r, cfg)
		if !ok {
			return
		}

		r.Body = http.MaxBytesReader(w, r.Body, 1<<20) // 1 MiB max event payload
		var req ingestion.IngestRequest
		dec := json.NewDecoder(r.Body)
		if err := dec.Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json request body"})
			return
		}
		if dec.More() {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "unexpected trailing json payload"})
			return
		}
		req.TenantID = tenantID
		req.TraceID = traceID

		ingestAndRespond(w, observability.WithTraceID(r.Context(), traceID), cfg, req, traceID)
	}
}

func handleIngestWebhook(cfg ServerConfig) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		tenantID, traceID, ok := authenticateAndTrace(w, r, cfg)
		if !ok {
			return
		}

		source := strings.TrimSpace(r.PathValue("source"))
		rawBody, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read webhook body"})
			return
		}

		if cfg.WebhookSecret != "" {
			sig := strings.TrimSpace(r.Header.Get("X-Syncit-Signature"))
			if err := connectors.VerifyHMACSHA256(cfg.WebhookSecret, rawBody, sig); err != nil {
				writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid webhook signature"})
				return
			}
		}

		req, err := connectors.NormalizeWebhook(source, rawBody)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		req.TenantID = tenantID
		req.TraceID = traceID

		ingestAndRespond(w, observability.WithTraceID(r.Context(), traceID), cfg, req, traceID)
	}
}

func authenticateAndTrace(w http.ResponseWriter, r *http.Request, cfg ServerConfig) (uuid.UUID, string, bool) {
	token := extractBearerToken(r.Header.Get("Authorization"))
	tenantID, err := tenant.Authenticate(r.Context(), cfg.Pool, token)
	if err != nil {
		if errors.Is(err, tenant.ErrUnauthorized) {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return uuid.Nil, "", false
		}
		cfg.Logger.Error("tenant authentication error", "error", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "authentication failure"})
		return uuid.Nil, "", false
	}

	traceID := strings.TrimSpace(r.Header.Get("X-Trace-ID"))
	if traceID == "" {
		traceID = uuid.NewString()
	}
	return tenantID, traceID, true
}

func ingestAndRespond(w http.ResponseWriter, ctx context.Context, cfg ServerConfig, req ingestion.IngestRequest, traceID string) {
	receipt, err := cfg.Ingestor.Ingest(ctx, req)
	if err != nil {
		switch {
		case errors.Is(err, ingestion.ErrBackpressure):
			cfg.Metrics.IncIngest("backpressure")
			w.Header().Set("Retry-After", "1")
			writeJSON(w, http.StatusTooManyRequests, map[string]string{"status": "rate_limited", "error": err.Error()})
		case errors.Is(err, ingestion.ErrValidation):
			cfg.Metrics.IncIngest("invalid")
			writeJSON(w, http.StatusBadRequest, map[string]string{"status": "invalid_request", "error": err.Error()})
		case errors.Is(err, ingestion.ErrIdempotencyConflict):
			cfg.Metrics.IncIngest("conflict")
			writeJSON(w, http.StatusConflict, map[string]string{"status": "idempotency_conflict", "error": err.Error()})
		default:
			cfg.Metrics.IncIngest("error")
			cfg.Logger.Error("ingestion failed", "tenant_id", req.TenantID, "trace_id", traceID, "error", err)
			writeJSON(w, http.StatusInternalServerError, map[string]string{"status": "internal_error", "error": "ingestion failed"})
		}
		return
	}

	statusCode := http.StatusAccepted
	if receipt.Status == ingestion.StatusDuplicateAccepted {
		cfg.Metrics.IncIngest("duplicate")
		statusCode = http.StatusOK
	} else {
		cfg.Metrics.IncIngest("accepted")
	}
	w.Header().Set("X-Trace-ID", traceID)
	writeJSON(w, statusCode, receipt)
}

func handleDevMockWebhook(cfg ServerConfig) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		rawBody, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read webhook body"})
			return
		}
		idempKey := r.Header.Get("Idempotency-Key")
		if cfg.Logger != nil {
			cfg.Logger.Info("dev mock webhook received", "idempotency_key", idempKey, "body", string(rawBody))
		}
		writeJSON(w, http.StatusOK, map[string]string{
			"status":          "delivered",
			"idempotency_key": idempKey,
		})
	}
}

func extractBearerToken(header string) string {
	parts := strings.SplitN(strings.TrimSpace(header), " ", 2)
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
		return ""
	}
	return strings.TrimSpace(parts[1])
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func (h *handlerEnv) requireAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if _, ok := h.authenticate(w, r); !ok {
			return
		}
		next(w, r)
	}
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (sr *statusRecorder) WriteHeader(code int) {
	sr.status = code
	sr.ResponseWriter.WriteHeader(code)
}

func metricsMiddleware(m *observability.Metrics, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		route := r.Pattern
		if route == "" {
			route = r.Method + " " + r.URL.Path
		}
		m.ObserveHTTP(route, rec.status, time.Since(start))
	})
}

func corsMiddleware(allowedOrigins []string, next http.Handler) http.Handler {
	allowed := make(map[string]struct{}, len(allowedOrigins))
	for _, origin := range allowedOrigins {
		if trimmed := strings.TrimSpace(origin); trimmed != "" {
			allowed[trimmed] = struct{}{}
		}
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		if origin != "" {
			if _, ok := allowed[origin]; ok {
				w.Header().Set("Access-Control-Allow-Origin", origin)
				w.Header().Set("Vary", "Origin")
				w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PATCH, OPTIONS")
				w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type")
			}
			if r.Method == http.MethodOptions {
				w.WriteHeader(http.StatusNoContent)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}
