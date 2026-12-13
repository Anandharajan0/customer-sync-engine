package testutil

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Anandharajan0/customer-sync-engine/internal/db"
	"github.com/Anandharajan0/customer-sync-engine/internal/migrate"
)

const (
	defaultAdminURL = "postgres://postgres:postgres@127.0.0.1:55432/postgres?sslmode=disable"
)

var testDBSeq atomic.Uint64

// TestDB holds isolated PostgreSQL pools for integration tests.
type TestDB struct {
	AdminPool *pgxpool.Pool
	AppPool   *pgxpool.Pool
	DBName    string
	AdminURL  string
	AppURL    string
}

// SetupTestDB creates a fresh isolated PostgreSQL database, runs Syncit + River migrations,
// and returns both an admin pool and a restricted syncit_app pool.
func SetupTestDB(t *testing.T) *TestDB {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	baseAdminURL := os.Getenv("SYNCIT_TEST_ADMIN_DATABASE_URL")
	if baseAdminURL == "" {
		baseAdminURL = defaultAdminURL
	}

	rootPool, err := db.NewPool(ctx, baseAdminURL, 1, 4)
	if err != nil {
		t.Fatalf("connect postgres for test setup (%s): %v", baseAdminURL, err)
	}

	dbName := fmt.Sprintf("syncit_test_%d_%d_%d", os.Getpid(), time.Now().UnixNano(), testDBSeq.Add(1))
	if _, err := rootPool.Exec(ctx, fmt.Sprintf(`CREATE DATABASE %s`, dbName)); err != nil {
		rootPool.Close()
		t.Fatalf("create test database %s: %v", dbName, err)
	}

	adminURL := replaceDBName(baseAdminURL, dbName)
	appURL := replaceUserAndDB(baseAdminURL, "syncit_app", "syncit_dev_pass", dbName)

	adminPool, err := db.NewPool(ctx, adminURL, 1, 8)
	if err != nil {
		_, _ = rootPool.Exec(context.Background(), fmt.Sprintf(`DROP DATABASE IF EXISTS %s WITH (FORCE)`, dbName))
		rootPool.Close()
		t.Fatalf("connect test admin pool: %v", err)
	}

	if err := migrate.Run(ctx, adminPool); err != nil {
		adminPool.Close()
		_, _ = rootPool.Exec(context.Background(), fmt.Sprintf(`DROP DATABASE IF EXISTS %s WITH (FORCE)`, dbName))
		rootPool.Close()
		t.Fatalf("run migrations on %s: %v", dbName, err)
	}

	appPool, err := db.NewPool(ctx, appURL, 1, 12)
	if err != nil {
		adminPool.Close()
		_, _ = rootPool.Exec(context.Background(), fmt.Sprintf(`DROP DATABASE IF EXISTS %s WITH (FORCE)`, dbName))
		rootPool.Close()
		t.Fatalf("connect syncit_app pool: %v", err)
	}

	tdb := &TestDB{
		AdminPool: adminPool,
		AppPool:   appPool,
		DBName:    dbName,
		AdminURL:  adminURL,
		AppURL:    appURL,
	}

	t.Cleanup(func() {
		appPool.Close()
		adminPool.Close()
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanCancel()
		_, _ = rootPool.Exec(cleanCtx, fmt.Sprintf(`DROP DATABASE IF EXISTS %s WITH (FORCE)`, dbName))
		rootPool.Close()
	})

	return tdb
}

func replaceDBName(dsn, newDB string) string {
	// Handles postgres://user:pass@host:port/dbname?query
	idx := strings.LastIndex(dsn, "/")
	if idx == -1 {
		return dsn
	}
	rest := dsn[idx+1:]
	if qIdx := strings.Index(rest, "?"); qIdx != -1 {
		return dsn[:idx+1] + newDB + rest[qIdx:]
	}
	return dsn[:idx+1] + newDB
}

func replaceUserAndDB(dsn, user, pass, newDB string) string {
	withDB := replaceDBName(dsn, newDB)
	schemeIdx := strings.Index(withDB, "://")
	atIdx := strings.Index(withDB, "@")
	if schemeIdx == -1 || atIdx == -1 {
		return withDB
	}
	return withDB[:schemeIdx+3] + user + ":" + pass + withDB[atIdx:]
}

// ReplaceHostPort rewrites the host:port authority segment of a postgres:// DSN.
func ReplaceHostPort(dsn, hostPort string) string {
	atIdx := strings.Index(dsn, "@")
	if atIdx == -1 {
		return dsn
	}
	rest := dsn[atIdx+1:]
	slashIdx := strings.Index(rest, "/")
	if slashIdx == -1 {
		return dsn[:atIdx+1] + hostPort
	}
	return dsn[:atIdx+1] + hostPort + rest[slashIdx:]
}

// HostPortFromDSN extracts the host:port segment from a postgres:// DSN.
func HostPortFromDSN(dsn string) string {
	atIdx := strings.Index(dsn, "@")
	if atIdx == -1 {
		return ""
	}
	rest := dsn[atIdx+1:]
	if slashIdx := strings.Index(rest, "/"); slashIdx != -1 {
		return rest[:slashIdx]
	}
	return rest
}
