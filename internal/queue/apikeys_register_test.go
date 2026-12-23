package queue_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/vasistamagam/distributed-jobscheduler/internal/queue"
	"github.com/vasistamagam/distributed-jobscheduler/internal/testdb"
)

func authorized(t *testing.T, s *queue.Store, key string) string {
	t.Helper()
	tenant, err := s.TenantForKey(context.Background(), key)
	if errors.Is(err, queue.ErrUnauthorized) {
		return ""
	}
	if err != nil {
		t.Fatal(err)
	}
	return tenant
}

func TestGenerateAPIKeyIsRandomAndWellFormed(t *testing.T) {
	a, err := queue.GenerateAPIKey()
	if err != nil {
		t.Fatal(err)
	}
	b, _ := queue.GenerateAPIKey()
	if a == b || !strings.HasPrefix(a, "js_") || len(a) != 3+43 {
		t.Fatalf("keys %q and %q: want distinct js_ + 43 base64url chars", a, b)
	}
}

func TestRegisterAPIKeyIsIdempotentAndNeverRevives(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	key, _ := queue.GenerateAPIKey()

	for i := range 3 { // the operator calls this on every reconcile
		if err := s.RegisterAPIKey(ctx, "acme", "k8s/ns/acme", key); err != nil {
			t.Fatalf("register #%d: %v", i, err)
		}
	}
	if got := authorized(t, s, key); got != "acme" {
		t.Fatalf("registered key resolves to %q", got)
	}

	// Another tenant claiming the same key must be refused and must not take it over.
	if err := s.RegisterAPIKey(ctx, "evil", "x", key); !errors.Is(err, queue.ErrKeyOtherTenant) {
		t.Fatalf("cross-tenant register = %v, want ErrKeyOtherTenant", err)
	}
	if got := authorized(t, s, key); got != "acme" {
		t.Fatalf("after the refused register the key resolves to %q", got)
	}

	// Once revoked, registering again reports it and leaves it revoked.
	if _, err := s.RevokeTenantKeys(ctx, "acme"); err != nil {
		t.Fatal(err)
	}
	if err := s.RegisterAPIKey(ctx, "acme", "k8s/ns/acme", key); !errors.Is(err, queue.ErrKeyRevoked) {
		t.Fatalf("register of a revoked key = %v, want ErrKeyRevoked", err)
	}
	if got := authorized(t, s, key); got != "" {
		t.Fatal("a revoked key was revived")
	}
}

func TestRevokeOtherKeysTouchesOnlySameNamedKeysAndIsRepeatable(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	old, _ := queue.GenerateAPIKey()
	cur, _ := queue.GenerateAPIKey()
	byHand, _ := s.CreateAPIKey(ctx, "acme", "ci-pipeline")
	otherTenant, _ := queue.GenerateAPIKey()
	for _, r := range []struct{ tenant, name, key string }{
		{"acme", "k8s/ns/acme", old}, {"acme", "k8s/ns/acme", cur}, {"globex", "k8s/ns/acme", otherTenant},
	} {
		if err := s.RegisterAPIKey(ctx, r.tenant, r.name, r.key); err != nil {
			t.Fatal(err)
		}
	}

	n, err := s.RevokeOtherKeys(ctx, "acme", "k8s/ns/acme", cur)
	if err != nil || n != 1 {
		t.Fatalf("revoked %d (err %v), want 1", n, err)
	}
	if authorized(t, s, old) != "" || authorized(t, s, cur) != "acme" || authorized(t, s, byHand) != "acme" || authorized(t, s, otherTenant) != "globex" {
		t.Fatal("rotation revoked the wrong keys: only the old key of the same name and tenant may stop working")
	}
	if n, _ := s.RevokeOtherKeys(ctx, "acme", "k8s/ns/acme", cur); n != 0 {
		t.Fatalf("second revoke affected %d rows, want 0", n)
	}
}

func TestRevokeTenantKeysLeavesOtherTenantsAlone(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	a1, _ := s.CreateAPIKey(ctx, "acme", "one")
	a2, _ := s.CreateAPIKey(ctx, "acme", "two")
	g, _ := s.CreateAPIKey(ctx, "globex", "one")
	n, err := s.RevokeTenantKeys(ctx, "acme")
	if err != nil || n != 2 {
		t.Fatalf("revoked %d (err %v), want 2", n, err)
	}
	if authorized(t, s, a1) != "" || authorized(t, s, a2) != "" || authorized(t, s, g) != "globex" {
		t.Fatal("wrong keys revoked")
	}
}

// registerAged registers a key under name and backdates its created_at by age. The grace period is measured from
// created_at on the database clock, so moving created_at back is how a test makes time pass.
func registerAged(t *testing.T, s *queue.Store, pool *pgxpool.Pool, tenant, name string, age time.Duration) string {
	t.Helper()
	key, _ := queue.GenerateAPIKey()
	if err := s.RegisterAPIKey(context.Background(), tenant, name, key); err != nil {
		t.Fatal(err)
	}
	registerAgedMove(t, pool, key, age)
	return key
}

func TestRetireSupersededKeysKeepsTheOldKeyForTheGracePeriod(t *testing.T) {
	pool := testdb.New(t, 20)
	s := queue.New(pool)
	ctx := context.Background()
	const name = "k8s/ns/acme"
	old := registerAged(t, s, pool, "acme", name, 3*time.Hour)
	cur := registerAged(t, s, pool, "acme", name, 0) // the successor, registered just now
	byHand, _ := s.CreateAPIKey(ctx, "acme", "ci-pipeline")
	other := registerAged(t, s, pool, "globex", name, 3*time.Hour)

	// Within the window both keys work, and the call says when the old one is due.
	r, err := s.RetireSupersededKeys(ctx, "acme", name, cur, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if r.Revoked != 0 || r.Pending != 1 || r.NextIn < 59*time.Minute || r.NextIn > time.Hour {
		t.Fatalf("inside the window: %+v, want 0 revoked, 1 pending, due in just under an hour", r)
	}
	if authorized(t, s, old) != "acme" || authorized(t, s, cur) != "acme" {
		t.Fatal("inside the grace period both the old and the new key must work")
	}

	// The successor is 2 h old now, past the 1 h grace: the old key goes, nothing else does.
	registerAgedMove(t, pool, cur, 2*time.Hour)
	r, err = s.RetireSupersededKeys(ctx, "acme", name, cur, time.Hour)
	if err != nil || r.Revoked != 1 || r.Pending != 0 || r.NextIn != 0 {
		t.Fatalf("after the window: %+v (err %v), want 1 revoked, none pending", r, err)
	}
	if authorized(t, s, old) != "" || authorized(t, s, cur) != "acme" || authorized(t, s, byHand) != "acme" || authorized(t, s, other) != "globex" {
		t.Fatal("only the superseded key of this tenant and name may stop working")
	}
	if again, _ := s.RetireSupersededKeys(ctx, "acme", name, cur, time.Hour); again.Revoked != 0 || again.Pending != 0 {
		t.Fatalf("a repeated call did something: %+v", again)
	}
}

// Rotating twice inside one window: each old key gets the grace period counted from the moment ITS successor was
// registered. Counting from the newest key instead would keep the first key alive far past its own window.
func TestRetireSupersededKeysCountsFromEachKeysSuccessor(t *testing.T) {
	pool := testdb.New(t, 20)
	s := queue.New(pool)
	ctx := context.Background()
	const name = "k8s/ns/acme"
	k1 := registerAged(t, s, pool, "acme", name, 3*time.Hour)
	k2 := registerAged(t, s, pool, "acme", name, 30*time.Minute) // replaced k1 30 min ago
	k3 := registerAged(t, s, pool, "acme", name, 0)              // replaced k2 just now; the current key

	r, err := s.RetireSupersededKeys(ctx, "acme", name, k3, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	// k1 is due in 30 min (its successor k2 is 30 min old), k2 in a full hour.
	if r.Revoked != 0 || r.Pending != 2 || r.NextIn < 29*time.Minute || r.NextIn > 30*time.Minute {
		t.Fatalf("%+v, want 2 pending and the first due in just under 30 minutes (counting from k3 would say an hour)", r)
	}

	registerAgedMove(t, pool, k2, 90*time.Minute) // k2 is 90 min old: k1's window (1 h) is over, k2's is not
	r, err = s.RetireSupersededKeys(ctx, "acme", name, k3, time.Hour)
	if err != nil || r.Revoked != 1 || r.Pending != 1 {
		t.Fatalf("%+v (err %v), want only k1 revoked and k2 still pending", r, err)
	}
	if authorized(t, s, k1) != "" || authorized(t, s, k2) != "acme" || authorized(t, s, k3) != "acme" {
		t.Fatal("k1 must be gone while k2 and k3 still work")
	}
}

func TestRetireSupersededKeysWithoutGraceIsImmediateAndAKeyWithNoSuccessorIsRevoked(t *testing.T) {
	pool := testdb.New(t, 20)
	s := queue.New(pool)
	ctx := context.Background()
	const name = "k8s/ns/acme"
	old := registerAged(t, s, pool, "acme", name, time.Hour)
	cur := registerAged(t, s, pool, "acme", name, 0)
	if r, err := s.RetireSupersededKeys(ctx, "acme", name, cur, 0); err != nil || r.Revoked != 1 || authorized(t, s, old) != "" {
		t.Fatalf("grace 0: %+v (err %v), want the old key revoked at once", r, err)
	}

	// The Secret was put back to an OLDER key: the newer one has no successor, so with a grace period it is revoked
	// now instead of being pending forever.
	newer := registerAged(t, s, pool, "acme", name, 0)
	older := registerAged(t, s, pool, "acme", name, 2*time.Hour)
	r, err := s.RetireSupersededKeys(ctx, "acme", name, older, time.Hour)
	if err != nil || authorized(t, s, newer) != "" || authorized(t, s, older) != "acme" {
		t.Fatalf("%+v (err %v): the key newer than the current one has nothing to overlap with and must be revoked", r, err)
	}
}

// registerAgedMove sets an existing key's age.
func registerAgedMove(t *testing.T, pool *pgxpool.Pool, key string, age time.Duration) {
	t.Helper()
	sum := sha256.Sum256([]byte(key))
	if _, err := pool.Exec(context.Background(),
		`UPDATE api_keys SET created_at = now() - make_interval(secs => $2) WHERE key_hash = $1`, sum[:], age.Seconds()); err != nil {
		t.Fatal(err)
	}
}
