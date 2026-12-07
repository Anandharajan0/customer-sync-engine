package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/Anandharajan0/customer-sync-engine/internal/config"
	"github.com/Anandharajan0/customer-sync-engine/internal/db"
	"github.com/Anandharajan0/customer-sync-engine/internal/migrate"
	"github.com/Anandharajan0/customer-sync-engine/internal/observability"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logger := observability.NewLogger("syncit-migrate", os.Getenv("SYNCIT_LOG_LEVEL"))

	cfg, err := config.LoadFromEnv()
	if err != nil {
		logger.Error("invalid configuration", "error", err)
		os.Exit(1)
	}

	pool, err := db.NewPool(ctx, cfg.AdminDatabaseURL, 1, 4)
	if err != nil {
		logger.Error("connect admin database failed", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	if err := migrate.Run(ctx, pool); err != nil {
		logger.Error("migrations failed", "error", err)
		os.Exit(1)
	}

	logger.Info("migrations completed successfully")
}
