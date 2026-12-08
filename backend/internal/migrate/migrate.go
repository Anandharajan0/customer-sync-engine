package migrate

import (
	"context"
	"fmt"
	"io/fs"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivermigrate"

	"github.com/Anandharajan0/customer-sync-engine/migrations"
)

// Run applies Syncit schema migrations and River Queue PostgreSQL migrations idempotently.
func Run(ctx context.Context, adminPool *pgxpool.Pool) error {
	if err := applySyncitMigrations(ctx, adminPool); err != nil {
		return fmt.Errorf("apply syncit migrations: %w", err)
	}

	riverMigrator, err := rivermigrate.New(riverpgxv5.New(adminPool), nil)
	if err != nil {
		return fmt.Errorf("create river migrator: %w", err)
	}
	if _, err := riverMigrator.Migrate(ctx, rivermigrate.DirectionUp, nil); err != nil {
		return fmt.Errorf("run river migrations: %w", err)
	}

	if err := grantRiverPrivileges(ctx, adminPool); err != nil {
		return fmt.Errorf("grant river privileges: %w", err)
	}
	return nil
}

func applySyncitMigrations(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS syncit_schema_migrations (
			version TEXT PRIMARY KEY,
			applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
		)
	`)
	if err != nil {
		return fmt.Errorf("ensure syncit_schema_migrations: %w", err)
	}

	entries, err := fs.ReadDir(migrations.Files, ".")
	if err != nil {
		return fmt.Errorf("read embedded migrations: %w", err)
	}

	var files []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".sql") {
			files = append(files, e.Name())
		}
	}
	sort.Strings(files)

	for _, name := range files {
		var alreadyApplied bool
		err := pool.QueryRow(ctx,
			`SELECT EXISTS(SELECT 1 FROM syncit_schema_migrations WHERE version = $1)`,
			name,
		).Scan(&alreadyApplied)
		if err != nil {
			return fmt.Errorf("check migration %s: %w", name, err)
		}
		if alreadyApplied {
			continue
		}

		sqlBytes, err := fs.ReadFile(migrations.Files, name)
		if err != nil {
			return fmt.Errorf("read migration %s: %w", name, err)
		}

		tx, err := pool.BeginTx(ctx, pgx.TxOptions{})
		if err != nil {
			return fmt.Errorf("begin migration tx %s: %w", name, err)
		}
		if _, err := tx.Exec(ctx, string(sqlBytes)); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("execute migration %s: %w", name, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO syncit_schema_migrations (version) VALUES ($1)`, name); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("record migration %s: %w", name, err)
		}
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("commit migration %s: %w", name, err)
		}
	}
	return nil
}

func grantRiverPrivileges(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, `
		DO $$
		DECLARE
			tbl text;
			seq text;
		BEGIN
			FOR tbl IN
				SELECT tablename FROM pg_tables
				WHERE schemaname = 'public' AND tablename LIKE 'river_%'
			LOOP
				EXECUTE format('GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE %I TO syncit_app', tbl);
			END LOOP;

			FOR seq IN
				SELECT sequencename FROM pg_sequences
				WHERE schemaname = 'public' AND sequencename LIKE 'river_%'
			LOOP
				EXECUTE format('GRANT USAGE, SELECT, UPDATE ON SEQUENCE %I TO syncit_app', seq);
			END LOOP;
		END
		$$;
	`)
	return err
}
