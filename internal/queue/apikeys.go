package queue

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// ErrUnauthorized means the API key is unknown or revoked.
var ErrUnauthorized = errors.New("unauthorized")

var (
	// ErrKeyRevoked: RegisterAPIKey found the key already registered and revoked. A revoked key is never revived.
	ErrKeyRevoked = errors.New("api key is revoked")
	// ErrKeyOtherTenant: RegisterAPIKey found the key registered to a different tenant.
	ErrKeyOtherTenant = errors.New("api key is registered to another tenant")
)

// hashKey is a plain SHA-256: API keys are 256-bit random values, so a slow password hash
// (bcrypt/argon2) would add latency to every request without adding security.
func hashKey(key string) []byte {
	h := sha256.Sum256([]byte(key))
	return h[:]
}

// GenerateAPIKey returns a new random key: "js_" and 256 bits, base64url. Nothing is stored.
func GenerateAPIKey() (string, error) {
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("generate key: %w", err)
	}
	return "js_" + base64.RawURLEncoding.EncodeToString(raw[:]), nil
}

// CreateAPIKey mints a new key for the tenant. The plaintext is returned exactly once and
// only its hash is stored.
func (s *Store) CreateAPIKey(ctx context.Context, tenantID, name string) (string, error) {
	key, err := GenerateAPIKey()
	if err != nil {
		return "", err
	}
	if _, err := s.pool.Exec(ctx,
		`INSERT INTO api_keys (key_hash, tenant_id, name) VALUES ($1, $2, $3)`,
		hashKey(key), tenantID, name); err != nil {
		return "", fmt.Errorf("store key: %w", err)
	}
	return key, nil
}

// TenantForKey resolves an API key to its tenant. The tenant always comes from here,
// never from the request body.
func (s *Store) TenantForKey(ctx context.Context, key string) (string, error) {
	var tenant string
	err := s.pool.QueryRow(ctx,
		`SELECT tenant_id FROM api_keys WHERE key_hash = $1 AND revoked_at IS NULL`,
		hashKey(key)).Scan(&tenant)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrUnauthorized
	}
	if err != nil {
		return "", fmt.Errorf("lookup key: %w", err)
	}
	return tenant, nil
}

// RegisterAPIKey stores a key somebody else generated (the Kubernetes operator keeps the plaintext in a Secret
// and needs the registration to be repeatable). It is idempotent: registering a key that is already active for
// the same tenant is a no-op. It refuses, rather than repairs, two situations: the key exists but is revoked
// (ErrKeyRevoked: never revive a key someone revoked), or it belongs to another tenant (ErrKeyOtherTenant: a Secret
// edited to hold someone else's key must not be accepted as this tenant's).
func (s *Store) RegisterAPIKey(ctx context.Context, tenantID, name, key string) error {
	h := hashKey(key)
	tag, err := s.pool.Exec(ctx,
		`INSERT INTO api_keys (key_hash, tenant_id, name) VALUES ($1, $2, $3) ON CONFLICT (key_hash) DO NOTHING`,
		h, tenantID, name)
	if err != nil {
		return fmt.Errorf("register key: %w", err)
	}
	if tag.RowsAffected() == 1 {
		return nil
	}
	var owner string
	var revoked bool
	if err := s.pool.QueryRow(ctx, `SELECT tenant_id, revoked_at IS NOT NULL FROM api_keys WHERE key_hash = $1`, h).
		Scan(&owner, &revoked); err != nil {
		return fmt.Errorf("register key: look up existing: %w", err)
	}
	switch {
	case owner != tenantID:
		return ErrKeyOtherTenant
	case revoked:
		return ErrKeyRevoked
	}
	return nil
}

// RevokeOtherKeys revokes the tenant's active keys that have this exact name, except the one given. It completes a
// rotation: register the new key first, then revoke the old ones. Keys with other names (made by hand) are untouched.
func (s *Store) RevokeOtherKeys(ctx context.Context, tenantID, name, keepKey string) (int64, error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE api_keys SET revoked_at = now()
		WHERE tenant_id = $1 AND name = $2 AND key_hash <> $3 AND revoked_at IS NULL`,
		tenantID, name, hashKey(keepKey))
	if err != nil {
		return 0, fmt.Errorf("revoke keys: %w", err)
	}
	return tag.RowsAffected(), nil
}

// KeyRetirement reports what RetireSupersededKeys did and what it is still waiting for.
type KeyRetirement struct {
	Revoked int64         // keys revoked by this call
	Pending int64         // superseded keys still valid because their grace period has not run out
	NextIn  time.Duration // until the first pending key is due (0 when nothing is pending)
}

// RetireSupersededKeys completes a rotation with an overlap window. Of the tenant's active keys with this name, other
// than keepKey (the current one), it revokes those whose grace period is over and reports the rest.
//
// A key is superseded at the moment the next key under the same name was registered (that key's created_at), and
// lives grace longer. Measuring from the successor, not from the newest key, matters when keys rotate twice inside
// one window: the first key still gets exactly grace after it was replaced, not more. A key with no successor at all
// (a Secret restored to an older key) is revoked at once: nothing it could still be overlapping with.
//
// grace <= 0 is the immediate form (RevokeOtherKeys). Every comparison uses the database clock, never the caller's.
// Repeatable: a second call with nothing due revokes nothing and returns the same Pending.
func (s *Store) RetireSupersededKeys(ctx context.Context, tenantID, name, keepKey string, grace time.Duration) (KeyRetirement, error) {
	if grace <= 0 {
		n, err := s.RevokeOtherKeys(ctx, tenantID, name, keepKey)
		return KeyRetirement{Revoked: n}, err
	}
	var res KeyRetirement
	var nextSecs *float64
	err := s.pool.QueryRow(ctx, `
		WITH cand AS (
			SELECT k.key_hash,
			       (SELECT min(n.created_at) FROM api_keys n
			         WHERE n.tenant_id = k.tenant_id AND n.name = k.name
			           AND n.revoked_at IS NULL AND n.created_at > k.created_at) AS superseded_at
			  FROM api_keys k
			 WHERE k.tenant_id = $1 AND k.name = $2 AND k.key_hash <> $3 AND k.revoked_at IS NULL
		), due AS (
			UPDATE api_keys SET revoked_at = now()
			 WHERE key_hash IN (SELECT key_hash FROM cand
			                     WHERE superseded_at IS NULL OR superseded_at <= now() - make_interval(secs => $4))
			RETURNING 1
		)
		SELECT (SELECT count(*) FROM due),
		       (SELECT count(*) FROM cand WHERE superseded_at > now() - make_interval(secs => $4)),
		       (SELECT extract(epoch FROM min(superseded_at) + make_interval(secs => $4) - now())
		          FROM cand WHERE superseded_at > now() - make_interval(secs => $4))`,
		tenantID, name, hashKey(keepKey), grace.Seconds()).Scan(&res.Revoked, &res.Pending, &nextSecs)
	if err != nil {
		return KeyRetirement{}, fmt.Errorf("retire superseded keys: %w", err)
	}
	if nextSecs != nil {
		res.NextIn = time.Duration(*nextSecs * float64(time.Second))
	}
	return res, nil
}

// RevokeTenantKeys revokes every active key of the tenant.
func (s *Store) RevokeTenantKeys(ctx context.Context, tenantID string) (int64, error) {
	tag, err := s.pool.Exec(ctx,
		`UPDATE api_keys SET revoked_at = now() WHERE tenant_id = $1 AND revoked_at IS NULL`, tenantID)
	if err != nil {
		return 0, fmt.Errorf("revoke tenant keys: %w", err)
	}
	return tag.RowsAffected(), nil
}
