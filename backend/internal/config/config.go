package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds runtime settings for Syncit API, worker, and migrator binaries.
type Config struct {
	Env               string
	APIAddr           string
	LogLevel          string
	DatabaseURL       string
	AdminDatabaseURL  string
	DBMaxConns        int32
	DBMinConns        int32
	IngestMaxInflight int
	WorkerConcurrency int
	ShutdownTimeout   time.Duration
	PprofEnabled      bool
	DevMockWebhook    bool
	WebhookSecret     string
	WorkflowTargetURL string
	CORSOrigins       []string
}

// LoadFromEnv loads configuration from environment variables with safe development defaults.
func LoadFromEnv() (Config, error) {
	env := getEnv("SYNCIT_ENV", "development")
	cfg := Config{
		Env:               env,
		APIAddr:           getEnv("SYNCIT_API_ADDR", "127.0.0.1:8080"),
		LogLevel:          getEnv("SYNCIT_LOG_LEVEL", "info"),
		DatabaseURL:       os.Getenv("SYNCIT_DATABASE_URL"),
		AdminDatabaseURL:  os.Getenv("SYNCIT_ADMIN_DATABASE_URL"),
		DBMaxConns:        int32(getEnvInt("SYNCIT_DB_MAX_CONNS", 25)),
		DBMinConns:        int32(getEnvInt("SYNCIT_DB_MIN_CONNS", 2)),
		IngestMaxInflight: getEnvInt("SYNCIT_INGEST_MAX_INFLIGHT", 200),
		WorkerConcurrency: getEnvInt("SYNCIT_WORKER_MAX_CONCURRENCY", 16),
		ShutdownTimeout:   getEnvDuration("SYNCIT_SHUTDOWN_TIMEOUT", 15*time.Second),
		PprofEnabled:      getEnvBool("SYNCIT_PPROF_ENABLED", false),
		DevMockWebhook:    getEnvBool("SYNCIT_DEV_MOCK_WEBHOOK", strings.EqualFold(env, "development")),
		WebhookSecret:     os.Getenv("SYNCIT_WEBHOOK_SECRET"),
		WorkflowTargetURL: os.Getenv("SYNCIT_WORKFLOW_TARGET_URL"),
		CORSOrigins:       parseCSV(getEnv("SYNCIT_CORS_ORIGINS", "http://localhost:5173,http://127.0.0.1:5173")),
	}

	if cfg.AdminDatabaseURL == "" {
		cfg.AdminDatabaseURL = cfg.DatabaseURL
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Validate checks critical configuration invariants before starting services.
func (c Config) Validate() error {
	if c.DatabaseURL == "" {
		return fmt.Errorf("SYNCIT_DATABASE_URL is required")
	}
	if c.DBMaxConns < 1 || c.DBMinConns < 0 || c.DBMinConns > c.DBMaxConns {
		return fmt.Errorf("invalid DB pool bounds: min=%d max=%d", c.DBMinConns, c.DBMaxConns)
	}
	if c.IngestMaxInflight < 1 {
		return fmt.Errorf("SYNCIT_INGEST_MAX_INFLIGHT must be >= 1")
	}
	if c.WorkerConcurrency < 1 {
		return fmt.Errorf("SYNCIT_WORKER_MAX_CONCURRENCY must be >= 1")
	}
	if c.ShutdownTimeout <= 0 {
		return fmt.Errorf("SYNCIT_SHUTDOWN_TIMEOUT must be positive")
	}
	return nil
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if parsed, err := strconv.Atoi(v); err == nil {
			return parsed
		}
	}
	return fallback
}

func getEnvBool(key string, fallback bool) bool {
	if v := os.Getenv(key); v != "" {
		if parsed, err := strconv.ParseBool(v); err == nil {
			return parsed
		}
	}
	return fallback
}

func getEnvDuration(key string, fallback time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if parsed, err := time.ParseDuration(v); err == nil {
			return parsed
		}
	}
	return fallback
}

func parseCSV(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}
