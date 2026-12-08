package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"

	"github.com/Anandharajan0/customer-sync-engine/internal/config"
	"github.com/Anandharajan0/customer-sync-engine/internal/db"
	"github.com/Anandharajan0/customer-sync-engine/internal/observability"
)

// NoopHeartbeatArgs is a foundation River job used to verify worker lifecycle in Phase 1.
type NoopHeartbeatArgs struct {
	Message string `json:"message"`
}

func (NoopHeartbeatArgs) Kind() string { return "system.noop_heartbeat" }

type noopHeartbeatWorker struct {
	river.WorkerDefaults[NoopHeartbeatArgs]
	logger *slog.Logger
}

func (w *noopHeartbeatWorker) Work(ctx context.Context, job *river.Job[NoopHeartbeatArgs]) error {
	raw, _ := json.Marshal(job.Args)
	w.logger.Info("processed heartbeat job", "job_id", job.ID, "args", string(raw))
	return nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cfg, err := config.LoadFromEnv()
	if err != nil {
		observability.NewLogger("syncit-worker", "info").Error("load config failed", "error", err)
		os.Exit(1)
	}

	logger := observability.NewLogger("syncit-worker", cfg.LogLevel)
	pool, err := db.NewPool(ctx, cfg.DatabaseURL, cfg.DBMinConns, cfg.DBMaxConns)
	if err != nil {
		logger.Error("database connection failed", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	workers := river.NewWorkers()
	river.AddWorker(workers, &noopHeartbeatWorker{logger: logger})

	riverClient, err := river.NewClient(riverpgxv5.New(pool), &river.Config{
		Queues: map[string]river.QueueConfig{
			river.QueueDefault: {MaxWorkers: cfg.WorkerConcurrency},
		},
		Workers: workers,
	})
	if err != nil {
		logger.Error("create river client failed", "error", err)
		os.Exit(1)
	}

	if err := riverClient.Start(ctx); err != nil {
		logger.Error("start river worker failed", "error", err)
		os.Exit(1)
	}
	logger.Info("syncit worker started", "max_workers", cfg.WorkerConcurrency)

	<-ctx.Done()
	logger.Info("shutting down syncit worker")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := riverClient.Stop(shutdownCtx); err != nil && ctx.Err() == nil {
		logger.Error("river worker graceful stop error", "error", err)
	}
	// Allow brief flush of pending logs.
	time.Sleep(50 * time.Millisecond)
}
