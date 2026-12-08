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
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Anandharajan0/customer-sync-engine/internal/connectors"
	"github.com/Anandharajan0/customer-sync-engine/internal/ingestion"
	"github.com/Anandharajan0/customer-sync-engine/internal/observability"
	"github.com/Anandharajan0/customer-sync-engine/internal/tenant"
)

// ServerConfig configures the Syncit HTTP gateway handler.
type ServerConfig struct {
	Pool          *pgxpool.Pool
	Ingestor      *ingestion.Service
	Logger        *slog.Logger
	PprofEnabled  bool
	WebhookSecret string
}

// NewHandler builds the HTTP router for health checks, event ingestion, webhooks, and diagnostics.
func NewHandler(cfg ServerConfig) http.Handler {
	mux := http.NewServeMux()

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

	mux.HandleFunc("POST /v1/events", handleIngestEvent(cfg))
	mux.HandleFunc("POST /v1/webhooks/{source}", handleIngestWebhook(cfg))

	if cfg.PprofEnabled {
		mux.HandleFunc("GET /debug/pprof/", pprof.Index)
		mux.HandleFunc("GET /debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("GET /debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)
	}

	return mux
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
			w.Header().Set("Retry-After", "1")
			writeJSON(w, http.StatusTooManyRequests, map[string]string{"status": "rate_limited", "error": err.Error()})
		case errors.Is(err, ingestion.ErrValidation):
			writeJSON(w, http.StatusBadRequest, map[string]string{"status": "invalid_request", "error": err.Error()})
		case errors.Is(err, ingestion.ErrIdempotencyConflict):
			writeJSON(w, http.StatusConflict, map[string]string{"status": "idempotency_conflict", "error": err.Error()})
		default:
			cfg.Logger.Error("ingestion failed", "tenant_id", req.TenantID, "trace_id", traceID, "error", err)
			writeJSON(w, http.StatusInternalServerError, map[string]string{"status": "internal_error", "error": "ingestion failed"})
		}
		return
	}

	statusCode := http.StatusAccepted
	if receipt.Status == ingestion.StatusDuplicateAccepted {
		statusCode = http.StatusOK
	}
	w.Header().Set("X-Trace-ID", traceID)
	writeJSON(w, statusCode, receipt)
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
