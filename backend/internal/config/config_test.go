package config

import (
	"testing"
	"time"
)

func TestLoadFromEnvValidation(t *testing.T) {
	t.Setenv("SYNCIT_DATABASE_URL", "")
	if _, err := LoadFromEnv(); err == nil {
		t.Fatal("expected error when SYNCIT_DATABASE_URL is empty")
	}

	t.Setenv("SYNCIT_DATABASE_URL", "postgres://syncit_app:pass@127.0.0.1:55432/syncit")
	t.Setenv("SYNCIT_DB_MIN_CONNS", "10")
	t.Setenv("SYNCIT_DB_MAX_CONNS", "5")
	if _, err := LoadFromEnv(); err == nil {
		t.Fatal("expected error when min conns > max conns")
	}

	t.Setenv("SYNCIT_DB_MIN_CONNS", "2")
	t.Setenv("SYNCIT_DB_MAX_CONNS", "20")
	t.Setenv("SYNCIT_SHUTDOWN_TIMEOUT", "10s")
	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("unexpected config error: %v", err)
	}
	if cfg.ShutdownTimeout != 10*time.Second {
		t.Fatalf("expected 10s shutdown timeout, got %v", cfg.ShutdownTimeout)
	}
	if cfg.AdminDatabaseURL != cfg.DatabaseURL {
		t.Fatalf("expected AdminDatabaseURL fallback to DatabaseURL")
	}
}
