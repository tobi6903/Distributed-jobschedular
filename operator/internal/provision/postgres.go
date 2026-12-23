// Package provision applies a Tenant's desired state to the scheduler's database: its API keys and its queue limits.
//
// The operator talks to Postgres directly, through the same queue.Store the API and jobctl use, because the scheduler
// has no admin HTTP API (tenants are rows, not a service). Every method is idempotent: the controller calls them on
// every reconcile and after every crash, and they converge instead of repeating work.
package provision

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/vasistamagam/distributed-jobscheduler/internal/queue"
)

// Errors the controller turns into conditions (they do not heal by retrying).
var (
	// ErrKeyRevoked: the scheduler has this key marked revoked. The operator never un-revokes a key; delete the Secret
	// to mint a new one.
	ErrKeyRevoked = errors.New("api key is revoked")
	// ErrKeyForeign: the key is registered to a different tenant (a Secret was edited to hold another tenant's key).
	ErrKeyForeign = errors.New("api key belongs to another tenant")
	// ErrInvalidLimit: the scheduler rejected a rule (the CRD's validation should make this unreachable).
	ErrInvalidLimit = queue.ErrInvalidLimit
)

// Limit is one queue rule for a tenant. Nil means "not limited" on that dimension.
type Limit struct {
	Queue         string
	MaxRunning    *int
	RatePerSecond *float64
	Burst         *int
	MaxBacklog    *int
}

// SyncResult reports what SyncLimits did.
type SyncResult struct {
	Total   int // rules the tenant has afterwards
	Changed int // rules written or deleted by this call (0 once converged)
}

// Postgres is the production implementation.
type Postgres struct {
	pool  *pgxpool.Pool
	store *queue.Store
}

// NewPostgres wraps a pool. The pool belongs to the caller.
func NewPostgres(pool *pgxpool.Pool) *Postgres {
	return &Postgres{pool: pool, store: queue.New(pool)}
}

// Ping reports whether the database answers (the operator's readiness check).
func (p *Postgres) Ping(ctx context.Context) error { return p.pool.Ping(ctx) }

// RegisterKey makes key a valid API key of tenantID. It is idempotent: registering an already-registered active key
// is a no-op. The key is generated and stored in a Secret BEFORE this call, so a crash between the two leaves a Secret
// whose key is simply registered on the next reconcile; the other order would lose the plaintext, which the database
// does not keep.
func (p *Postgres) RegisterKey(ctx context.Context, tenantID, name, key string) error {
	err := p.store.RegisterAPIKey(ctx, tenantID, name, key)
	switch {
	case errors.Is(err, queue.ErrKeyRevoked):
		return ErrKeyRevoked
	case errors.Is(err, queue.ErrKeyOtherTenant):
		return ErrKeyForeign
	}
	return err
}

// Retirement reports what RetireSupersededKeys did.
type Retirement struct {
	Revoked int           // keys revoked by this call
	Pending int           // superseded keys that still work because their grace period has not run out
	NextIn  time.Duration // until the first pending key is due; 0 when none is pending
}

// RetireSupersededKeys completes a rotation. Of the keys this operator registered under name for the tenant, other than
// key (the current one), it revokes those whose grace period is over (all of them at once when grace is 0) and reports
// the ones still inside it. The new key is registered first, so the tenant never has no working key. Keys made by hand
// with jobctl have other names and are left alone. Repeatable: with nothing due it changes nothing.
func (p *Postgres) RetireSupersededKeys(ctx context.Context, tenantID, name, key string, grace time.Duration) (Retirement, error) {
	r, err := p.store.RetireSupersededKeys(ctx, tenantID, name, key, grace)
	return Retirement{Revoked: int(r.Revoked), Pending: int(r.Pending), NextIn: r.NextIn}, err
}

// SyncLimits makes the tenant's rules exactly desired: missing or different ones are written, extra ones deleted.
// Rules whose stored values already match are not rewritten, so a converged tenant costs one SELECT per reconcile.
func (p *Postgres) SyncLimits(ctx context.Context, tenantID string, desired []Limit) (SyncResult, error) {
	all, err := p.store.ListLimits(ctx)
	if err != nil {
		return SyncResult{}, err
	}
	have := map[string]queue.Limit{}
	for _, l := range all {
		if l.TenantID == tenantID {
			have[l.Queue] = l
		}
	}
	var res SyncResult
	want := map[string]bool{}
	for _, d := range desired {
		want[d.Queue] = true
		w := normalize(d, tenantID)
		if cur, ok := have[d.Queue]; ok && sameLimit(cur, w) {
			continue
		}
		if err := p.store.SetLimit(ctx, w); err != nil {
			return res, fmt.Errorf("limit on queue %q: %w", d.Queue, err)
		}
		res.Changed++
	}
	for q := range have {
		if want[q] {
			continue
		}
		if err := p.store.DeleteLimit(ctx, q, tenantID); err != nil && !errors.Is(err, queue.ErrLimitNotFound) {
			return res, fmt.Errorf("delete limit on queue %q: %w", q, err)
		}
		res.Changed++
	}
	res.Total = len(desired)
	return res, nil
}

// Deprovision revokes all of the tenant's keys and deletes all of its limit rules. Jobs already stored are left to
// the retention reaper.
func (p *Postgres) Deprovision(ctx context.Context, tenantID string) error {
	if _, err := p.store.RevokeTenantKeys(ctx, tenantID); err != nil {
		return err
	}
	_, err := p.SyncLimits(ctx, tenantID, nil)
	return err
}

// normalize mirrors what queue.Store.SetLimit stores, so a rule that is already in place compares equal: a rate
// without a burst gets burst = ceil(rate), at least 1. TestSyncLimitsConverges fails if the two drift apart.
func normalize(d Limit, tenantID string) queue.Limit {
	l := queue.Limit{Queue: d.Queue, TenantID: tenantID, MaxRunning: d.MaxRunning, RatePerSecond: d.RatePerSecond,
		Burst: d.Burst, MaxBacklog: d.MaxBacklog}
	if l.RatePerSecond != nil && l.Burst == nil {
		b := max(1, int(math.Ceil(*l.RatePerSecond)))
		l.Burst = &b
	}
	return l
}

func sameLimit(a, b queue.Limit) bool {
	return eq(a.MaxRunning, b.MaxRunning) && eq(a.RatePerSecond, b.RatePerSecond) && eq(a.Burst, b.Burst) && eq(a.MaxBacklog, b.MaxBacklog)
}

func eq[T comparable](a, b *T) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}
