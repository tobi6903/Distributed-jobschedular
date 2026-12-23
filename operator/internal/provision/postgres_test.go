package provision_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/vasistamagam/distributed-jobscheduler/internal/queue"
	"github.com/vasistamagam/distributed-jobscheduler/internal/testdb"
	"github.com/vasistamagam/distributed-jobscheduler/operator/internal/provision"
)

func setup(t *testing.T) (*provision.Postgres, *queue.Store) {
	t.Helper()
	pool := testdb.New(t, 10)
	return provision.NewPostgres(pool), queue.New(pool)
}

func ip(v int) *int         { return &v }
func fp(v float64) *float64 { return &v }

func limitsOf(t *testing.T, s *queue.Store, tenant string) map[string]queue.Limit {
	t.Helper()
	all, err := s.ListLimits(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]queue.Limit{}
	for _, l := range all {
		if l.TenantID == tenant {
			out[l.Queue] = l
		}
	}
	return out
}

// A converged tenant must cost no writes. This is what fails if provision.normalize drifts away from what
// queue.Store.SetLimit stores (for example the default burst): the rule would look "different" on every reconcile
// and be rewritten, and its token bucket nudged, forever.
func TestSyncLimitsConverges(t *testing.T) {
	p, s := setup(t)
	ctx := context.Background()
	desired := []provision.Limit{
		{Queue: "default", MaxRunning: ip(4), RatePerSecond: fp(0.5)}, // no burst: SetLimit defaults it to 1
		{Queue: "email", MaxBacklog: ip(100)},
		{Queue: "bulk", RatePerSecond: fp(25), Burst: ip(60)},
	}
	res, err := p.SyncLimits(ctx, "acme", desired)
	if err != nil || res.Changed != 3 || res.Total != 3 {
		t.Fatalf("first sync = %+v, %v; want 3 written", res, err)
	}
	if l := limitsOf(t, s, "acme")["default"]; l.Burst == nil || *l.Burst != 1 || *l.RatePerSecond != 0.5 {
		t.Fatalf("default rule = %+v, want rate 0.5 burst 1", l)
	}
	for range 2 {
		if res, err := p.SyncLimits(ctx, "acme", desired); err != nil || res.Changed != 0 || res.Total != 3 {
			t.Fatalf("repeat sync = %+v, %v; want 0 changes", res, err)
		}
	}

	desired[0].MaxRunning = ip(8) // change one, drop another
	res, err = p.SyncLimits(ctx, "acme", desired[:2])
	if err != nil || res.Changed != 2 || res.Total != 2 {
		t.Fatalf("edit+remove sync = %+v, %v; want 2 changes", res, err)
	}
	got := limitsOf(t, s, "acme")
	if len(got) != 2 || *got["default"].MaxRunning != 8 || got["bulk"].Queue != "" {
		t.Fatalf("rules after edit = %+v", got)
	}
}

func TestSyncLimitsNeverTouchesOtherTenantsOrTheSharedRule(t *testing.T) {
	p, s := setup(t)
	ctx := context.Background()
	if err := s.SetLimit(ctx, queue.Limit{Queue: "default", TenantID: queue.AllTenants, MaxRunning: ip(50)}); err != nil {
		t.Fatal(err)
	}
	if err := s.SetLimit(ctx, queue.Limit{Queue: "default", TenantID: "globex", MaxRunning: ip(7)}); err != nil {
		t.Fatal(err)
	}
	if _, err := p.SyncLimits(ctx, "acme", []provision.Limit{{Queue: "default", MaxRunning: ip(1)}}); err != nil {
		t.Fatal(err)
	}
	if _, err := p.SyncLimits(ctx, "acme", nil); err != nil { // acme drops everything
		t.Fatal(err)
	}
	if got := limitsOf(t, s, "globex")["default"]; got.MaxRunning == nil || *got.MaxRunning != 7 {
		t.Fatalf("another tenant's rule changed: %+v", got)
	}
	if got := limitsOf(t, s, queue.AllTenants)["default"]; got.MaxRunning == nil || *got.MaxRunning != 50 {
		t.Fatalf("the shared '*' rule changed: %+v", got)
	}
}

func TestSyncLimitsRejectsWhatTheSchedulerRejects(t *testing.T) {
	p, _ := setup(t)
	_, err := p.SyncLimits(context.Background(), "acme", []provision.Limit{{Queue: "q", Burst: ip(5)}}) // burst without a rate
	if !errors.Is(err, provision.ErrInvalidLimit) {
		t.Fatalf("err = %v, want ErrInvalidLimit", err)
	}
}

func TestKeyRegistrationErrorsAreMapped(t *testing.T) {
	p, s := setup(t)
	ctx := context.Background()
	key, _ := queue.GenerateAPIKey()
	if err := p.RegisterKey(ctx, "acme", "k8s/ns/acme", key); err != nil {
		t.Fatal(err)
	}
	if err := p.RegisterKey(ctx, "acme", "k8s/ns/acme", key); err != nil {
		t.Fatalf("second register: %v", err)
	}
	if err := p.RegisterKey(ctx, "evil", "x", key); !errors.Is(err, provision.ErrKeyForeign) {
		t.Fatalf("foreign = %v", err)
	}
	if _, err := s.RevokeTenantKeys(ctx, "acme"); err != nil {
		t.Fatal(err)
	}
	if err := p.RegisterKey(ctx, "acme", "k8s/ns/acme", key); !errors.Is(err, provision.ErrKeyRevoked) {
		t.Fatalf("revoked = %v", err)
	}
}

func TestDeprovisionRevokesKeysAndRulesOfThatTenantOnly(t *testing.T) {
	p, s := setup(t)
	ctx := context.Background()
	mine, _ := s.CreateAPIKey(ctx, "acme", "by-hand") // even keys made by hand go: the tenant is being decommissioned
	other, _ := s.CreateAPIKey(ctx, "globex", "x")
	if _, err := p.SyncLimits(ctx, "acme", []provision.Limit{{Queue: "a", MaxRunning: ip(1)}}); err != nil {
		t.Fatal(err)
	}
	if _, err := p.SyncLimits(ctx, "globex", []provision.Limit{{Queue: "a", MaxRunning: ip(2)}}); err != nil {
		t.Fatal(err)
	}
	if err := p.Deprovision(ctx, "acme"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.TenantForKey(ctx, mine); !errors.Is(err, queue.ErrUnauthorized) {
		t.Fatal("acme's key still works")
	}
	if tenant, err := s.TenantForKey(ctx, other); err != nil || tenant != "globex" {
		t.Fatalf("globex's key: %q %v", tenant, err)
	}
	if len(limitsOf(t, s, "acme")) != 0 || len(limitsOf(t, s, "globex")) != 1 {
		t.Fatal("limits not scoped to the tenant")
	}
	if err := p.Deprovision(ctx, "acme"); err != nil { // repeatable: the finalizer may run again after a crash
		t.Fatalf("second deprovision: %v", err)
	}
}

// A tenant deleted while an old key is still inside its grace period loses that key too: the grace period is for
// rotation, not a way to keep access after the tenant is gone.
func TestDeprovisionAlsoRevokesAKeyStillInsideItsGracePeriod(t *testing.T) {
	p, s := setup(t)
	ctx := context.Background()
	old, _ := queue.GenerateAPIKey()
	cur, _ := queue.GenerateAPIKey()
	for _, k := range []string{old, cur} {
		if err := p.RegisterKey(ctx, "acme", "k8s/ns/acme", k); err != nil {
			t.Fatal(err)
		}
	}
	r, err := p.RetireSupersededKeys(ctx, "acme", "k8s/ns/acme", cur, time.Hour)
	if err != nil || r.Revoked != 0 || r.Pending != 1 || r.NextIn <= 0 {
		t.Fatalf("%+v (err %v), want the old key pending", r, err)
	}
	if _, err := s.TenantForKey(ctx, old); err != nil {
		t.Fatal("the old key must work inside its grace period")
	}
	if err := p.Deprovision(ctx, "acme"); err != nil {
		t.Fatal(err)
	}
	for name, k := range map[string]string{"old": old, "current": cur} {
		if _, err := s.TenantForKey(ctx, k); !errors.Is(err, queue.ErrUnauthorized) {
			t.Fatalf("the %s key still works after deprovision", name)
		}
	}
}
