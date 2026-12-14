package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"

	"github.com/Anandharajan0/customer-sync-engine/internal/api"
	"github.com/Anandharajan0/customer-sync-engine/internal/config"
	"github.com/Anandharajan0/customer-sync-engine/internal/db"
	"github.com/Anandharajan0/customer-sync-engine/internal/ingestion"
	"github.com/Anandharajan0/customer-sync-engine/internal/observability"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cfg, err := config.LoadFromEnv()
	if err != nil {
		observability.NewLogger("syncit-api", "info").Error("load config failed", "error", err)
		os.Exit(1)
	}

	logger := observability.NewLogger("syncit-api", cfg.LogLevel)
	pool, err := db.NewPool(ctx, cfg.DatabaseURL, cfg.DBMinConns, cfg.DBMaxConns)
	if err != nil {
		logger.Error("database connection failed", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	riverClient, err := river.NewClient(riverpgxv5.New(pool), &river.Config{})
	if err != nil {
		logger.Error("create river insert client failed", "error", err)
		os.Exit(1)
	}

	ingestor := ingestion.NewService(pool, riverClient, cfg.IngestMaxInflight, ingestion.FaultHooks{})
	metrics := observability.NewMetrics()
	handler := api.NewHandler(api.ServerConfig{
		Pool:              pool,
		Ingestor:          ingestor,
		RiverClient:       riverClient,
		Logger:            logger,
		Metrics:           metrics,
		PprofEnabled:      cfg.PprofEnabled,
		DevMockWebhook:    cfg.DevMockWebhook,
		WebhookSecret:     cfg.WebhookSecret,
		WorkflowTargetURL: cfg.WorkflowTargetURL,
		CORSOrigins:       cfg.CORSOrigins,
	})

	srv := &http.Server{
		Addr:              cfg.APIAddr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("starting syncit api", "addr", cfg.APIAddr, "env", cfg.Env)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
		logger.Info("shutting down syncit api")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			logger.Error("api graceful shutdown error", "error", err)
		}
	case err := <-errCh:
		if err != nil {
			logger.Error("api server failed", "error", err)
			os.Exit(1)
		}
	}
}
