package tenant

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Anandharajan0/customer-sync-engine/internal/db"
)

// ErrUnauthorized indicates missing, malformed, revoked, or inactive tenant credentials.
var ErrUnauthorized = errors.New("unauthorized tenant credentials")

// Tenant represents an isolated customer organization.
type Tenant struct {
	TenantID           uuid.UUID
	Slug               string
	Name               string
	Status             string
	ActiveGenerationID int64
}

// IssuedKey contains the plaintext API key returned once upon creation.
type IssuedKey struct {
	KeyID  uuid.UUID
	Prefix string
	RawKey string
}

// CreateTenant inserts a new tenant and initializes generation 1 as its active projection generation.
func CreateTenant(ctx context.Context, pool *pgxpool.Pool, slug, name string) (Tenant, error) {
	t := Tenant{
		TenantID:           uuid.New(),
		Slug:               slug,
		Name:               name,
		Status:             "active",
		ActiveGenerationID: 1,
	}

	err := db.WithTenantTx(ctx, pool, t.TenantID, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `
			INSERT INTO tenants (tenant_id, slug, name, status, active_generation_id)
			VALUES ($1, $2, $3, $4, $5)
		`, t.TenantID, t.Slug, t.Name, t.Status, t.ActiveGenerationID); err != nil {
			return fmt.Errorf("insert tenant: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO projection_generations (tenant_id, generation_id, status, reducer_version, scorer_version, promoted_at)
			VALUES ($1, 1, 'active', 'v1', 'v1', now())
		`, t.TenantID); err != nil {
			return fmt.Errorf("insert initial projection generation: %w", err)
		}
		return nil
	})
	if err != nil {
		return Tenant{}, err
	}
	return t, nil
}

// IssueAPIKey generates a random bearer key and stores only its SHA-256 hash.
func IssueAPIKey(ctx context.Context, pool *pgxpool.Pool, tenantID uuid.UUID, label string) (IssuedKey, error) {
	var rawBytes [24]byte
	if _, err := rand.Read(rawBytes[:]); err != nil {
		return IssuedKey{}, fmt.Errorf("generate random key: %w", err)
	}
	rawKey := "syncit_live_" + hex.EncodeToString(rawBytes[:])
	prefix := rawKey[:18]
	sum := sha256.Sum256([]byte(rawKey))

	keyID := uuid.New()
	_, err := pool.Exec(ctx, `
		INSERT INTO tenant_api_keys (key_id, tenant_id, key_prefix, key_hash, label)
		VALUES ($1, $2, $3, $4, $5)
	`, keyID, tenantID, prefix, sum[:], label)
	if err != nil {
		return IssuedKey{}, fmt.Errorf("store api key hash: %w", err)
	}
	return IssuedKey{
		KeyID:  keyID,
		Prefix: prefix,
		RawKey: rawKey,
	}, nil
}

// Authenticate validates a raw bearer token and returns the owning active tenant ID.
func Authenticate(ctx context.Context, pool *pgxpool.Pool, rawKey string) (uuid.UUID, error) {
	if rawKey == "" {
		return uuid.Nil, ErrUnauthorized
	}
	sum := sha256.Sum256([]byte(rawKey))

	var tenantID uuid.UUID
	var status string
	err := pool.QueryRow(ctx, `
		SELECT t.tenant_id, t.status
		FROM tenant_api_keys k
		JOIN tenants t ON t.tenant_id = k.tenant_id
		WHERE k.key_hash = $1 AND k.revoked_at IS NULL
	`, sum[:]).Scan(&tenantID, &status)
	if errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil, ErrUnauthorized
	}
	if err != nil {
		return uuid.Nil, fmt.Errorf("authenticate tenant key: %w", err)
	}
	if status != "active" {
		return uuid.Nil, ErrUnauthorized
	}
	return tenantID, nil
}
