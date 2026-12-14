package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"

	"github.com/Anandharajan0/customer-sync-engine/internal/ai"
	"github.com/Anandharajan0/customer-sync-engine/internal/config"
	"github.com/Anandharajan0/customer-sync-engine/internal/connectors"
	"github.com/Anandharajan0/customer-sync-engine/internal/db"
	"github.com/Anandharajan0/customer-sync-engine/internal/observability"
	"github.com/Anandharajan0/customer-sync-engine/internal/worker"
	"github.com/Anandharajan0/customer-sync-engine/internal/workflow"
)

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

	dispatcher := connectors.NewDispatcher(5*time.Second, connectors.NewCircuitBreaker(5, 30*time.Second))
	wfEngine := workflow.NewEngine(pool, dispatcher, ai.DeterministicBriefProvider{}, ai.Policy{
		MaxTokens:     1000,
		MaxCostMicros: 5000,
	})

	metrics := observability.NewMetrics()
	projWorker := worker.NewProcessAggregateEventWorker(pool, logger, worker.FaultHooks{}).WithMetrics(metrics)
	dispatchWorker := worker.NewDispatchWorkflowStepWorker(wfEngine, logger).WithMetrics(metrics)
	workers := river.NewWorkers()
	river.AddWorker(workers, projWorker)
	river.AddWorker(workers, dispatchWorker)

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

	projWorker.WithWorkflows(wfEngine, riverClient, cfg.WorkflowTargetURL)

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
	time.Sleep(50 * time.Millisecond)
}
