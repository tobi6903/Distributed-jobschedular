package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/vasistamagam/distributed-jobscheduler/operator/api/v1alpha1"
	"github.com/vasistamagam/distributed-jobscheduler/operator/internal/provision"
)

// fakeDB is an in-memory Provisioner that behaves like provision.Postgres: idempotent, and it never un-revokes.
type fakeDB struct {
	mu        sync.Mutex
	keys      map[string]keyRow // key -> row
	limits    map[string]map[string]provision.Limit
	failNext  error // returned by the next RegisterKey
	deprovCnt map[string]int
	writes    int // limit rows written, to prove a converged reconcile writes nothing

	// Grace-period model. The real clock lives in the database (queue.RetireSupersededKeys, tested against Postgres);
	// here "time passes" is a switch, so the controller's side can be tested: what it passes, reports and requeues.
	graces       []time.Duration // the grace each RetireSupersededKeys call was given
	graceElapsed bool            // when true, superseded keys are due
	nextIn       time.Duration   // what the fake reports as the time until the first pending key is due
}

type keyRow struct {
	tenant, name string
	revoked      bool
}

func newFakeDB() *fakeDB {
	return &fakeDB{keys: map[string]keyRow{}, limits: map[string]map[string]provision.Limit{}, deprovCnt: map[string]int{}}
}

func (f *fakeDB) RegisterKey(_ context.Context, tenantID, name, key string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failNext != nil {
		err := f.failNext
		f.failNext = nil
		return err
	}
	if row, ok := f.keys[key]; ok {
		switch {
		case row.tenant != tenantID:
			return provision.ErrKeyForeign
		case row.revoked:
			return provision.ErrKeyRevoked
		}
		return nil
	}
	f.keys[key] = keyRow{tenant: tenantID, name: name}
	return nil
}

func (f *fakeDB) RetireSupersededKeys(_ context.Context, tenantID, name, keep string, grace time.Duration) (provision.Retirement, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.graces = append(f.graces, grace)
	var res provision.Retirement
	for k, row := range f.keys {
		if row.tenant != tenantID || row.name != name || k == keep || row.revoked {
			continue
		}
		if grace <= 0 || f.graceElapsed {
			row.revoked = true
			f.keys[k] = row
			res.Revoked++
		} else {
			res.Pending++
			res.NextIn = f.nextIn
		}
	}
	return res, nil
}

func (f *fakeDB) SyncLimits(_ context.Context, tenantID string, desired []provision.Limit) (provision.SyncResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	have := f.limits[tenantID]
	if have == nil {
		have = map[string]provision.Limit{}
	}
	next := map[string]provision.Limit{}
	var res provision.SyncResult
	for _, d := range desired {
		next[d.Queue] = d
		if cur, ok := have[d.Queue]; !ok || limitString(cur) != limitString(d) {
			res.Changed++
			f.writes++
		}
	}
	for q := range have {
		if _, ok := next[q]; !ok {
			res.Changed++
		}
	}
	f.limits[tenantID] = next
	res.Total = len(desired)
	return res, nil
}

// limitString renders a Limit by value (a struct of pointers prints addresses).
func limitString(l provision.Limit) string {
	v := func(p any) string { return fmt.Sprintf("%v", p) }
	out := l.Queue
	if l.MaxRunning != nil {
		out += " run=" + v(*l.MaxRunning)
	}
	if l.RatePerSecond != nil {
		out += " rate=" + v(*l.RatePerSecond)
	}
	if l.Burst != nil {
		out += " burst=" + v(*l.Burst)
	}
	if l.MaxBacklog != nil {
		out += " backlog=" + v(*l.MaxBacklog)
	}
	return out
}

func (f *fakeDB) Deprovision(_ context.Context, tenantID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deprovCnt[tenantID]++
	for k, row := range f.keys {
		if row.tenant == tenantID {
			row.revoked = true
			f.keys[k] = row
		}
	}
	delete(f.limits, tenantID)
	return nil
}

func (f *fakeDB) activeKeys(tenantID string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for k, row := range f.keys {
		if row.tenant == tenantID && !row.revoked {
			out = append(out, k)
		}
	}
	return out
}

// ---- harness ----

type rig struct {
	t   *testing.T
	c   client.Client
	r   *TenantReconciler
	db  *fakeDB
	seq int
}

func newRig(t *testing.T, objs ...client.Object) *rig {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := v1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(objs...).WithStatusSubresource(&v1.Tenant{}).
		WithIndex(&v1.Tenant{}, IndexTenantID, func(o client.Object) []string { return []string{o.(*v1.Tenant).EffectiveTenantID()} }).
		Build()
	g := &rig{t: t, c: c, db: newFakeDB()}
	g.r = &TenantReconciler{
		Client: c, Secrets: c, Provisioner: g.db, Recorder: events.NewFakeRecorder(1000), Resync: time.Minute,
		NewKey: func() (string, error) { g.seq++; return fmt.Sprintf("js_test-key-number-%04d-xxxxxxxx", g.seq), nil },
	}
	return g
}

func tenant(ns, name string, created time.Time, mod func(*v1.Tenant)) *v1.Tenant {
	t := &v1.Tenant{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, UID: types.UID("uid-" + ns + "-" + name),
		CreationTimestamp: metav1.NewTime(created), Generation: 1}}
	if mod != nil {
		mod(t)
	}
	return t
}

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func (g *rig) reconcile(ns, name string) (ctrl.Result, error) {
	g.t.Helper()
	return g.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: name}})
}

func (g *rig) mustReconcile(ns, name string) {
	g.t.Helper()
	if _, err := g.reconcile(ns, name); err != nil {
		g.t.Fatalf("reconcile %s/%s: %v", ns, name, err)
	}
}

func (g *rig) tenant(ns, name string) *v1.Tenant {
	g.t.Helper()
	var t v1.Tenant
	if err := g.c.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: name}, &t); err != nil {
		g.t.Fatalf("get tenant: %v", err)
	}
	return &t
}

func (g *rig) secret(ns, name string) (*corev1.Secret, bool) {
	g.t.Helper()
	var s corev1.Secret
	err := g.c.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: name}, &s)
	if err != nil {
		return nil, false
	}
	return &s, true
}

func keyOf(s *corev1.Secret) string { return string(s.Data[SecretKey]) }

func cond(t *v1.Tenant, typ string) *metav1.Condition {
	return meta.FindStatusCondition(t.Status.Conditions, typ)
}

func (g *rig) wantCond(t *v1.Tenant, typ string, status metav1.ConditionStatus, reason string) {
	g.t.Helper()
	c := cond(t, typ)
	if c == nil || c.Status != status || (reason != "" && c.Reason != reason) {
		g.t.Fatalf("condition %s = %+v, want %s/%s (all: %+v)", typ, c, status, reason, t.Status.Conditions)
	}
}

func i32(v int32) *int32 { return &v }

func withLimits(t *v1.Tenant) {
	rate := resource.MustParse("500m")
	t.Spec.Limits = []v1.QueueLimit{{Queue: "default", MaxRunning: i32(4), RatePerSecond: &rate}, {Queue: "email", MaxBacklog: i32(100)}}
}

// ---- tests ----

func TestProvisionsKeySecretAndLimitsAndSettles(t *testing.T) {
	g := newRig(t, tenant("team-a", "acme", t0, withLimits))
	g.mustReconcile("team-a", "acme")

	got := g.tenant("team-a", "acme")
	if len(got.Finalizers) != 1 || got.Finalizers[0] != Finalizer {
		t.Fatalf("finalizers = %v", got.Finalizers)
	}
	s, ok := g.secret("team-a", "acme-api-key")
	if !ok {
		t.Fatal("Secret not created")
	}
	key := string(s.Data[SecretKey])
	if s.Labels[SecretOwnerLabel] != string(got.UID) || key == "" {
		t.Fatalf("secret labels=%v key=%q", s.Labels, key)
	}
	if row := g.db.keys[key]; row.tenant != "acme" || row.name != "k8s/team-a/acme" || row.revoked {
		t.Fatalf("key row = %+v", row)
	}
	if l := g.db.limits["acme"]["default"]; l.RatePerSecond == nil || *l.RatePerSecond != 0.5 || *l.MaxRunning != 4 {
		t.Fatalf("limit default = %+v (500m must become 0.5/s)", l)
	}
	g.wantCond(got, v1.ConditionReady, metav1.ConditionTrue, v1.ReasonProvisioned)
	if got.Status.AppliedLimits != 2 || got.Status.TenantID != "acme" || got.Status.KeySecretName != "acme-api-key" {
		t.Fatalf("status = %+v", got.Status)
	}

	// A second pass changes nothing: no new Secret, no new key, no limit writes.
	writes, keys, rv := g.db.writes, len(g.db.keys), g.tenant("team-a", "acme").ResourceVersion
	g.mustReconcile("team-a", "acme")
	if after := g.tenant("team-a", "acme").ResourceVersion; after != rv {
		t.Fatalf("a settled reconcile wrote to the Tenant (resourceVersion %s -> %s): every pass would hit the API server", rv, after)
	}
	if g.db.writes != writes || len(g.db.keys) != keys {
		t.Fatalf("a converged reconcile wrote (limit writes %d->%d, keys %d->%d)", writes, g.db.writes, keys, len(g.db.keys))
	}
}

// The Secret is created before the key is registered. If the registration fails (database down, crash), the next
// run must register THE SAME key, not mint a second one.
func TestCrashBetweenSecretAndRegistrationIsRepaired(t *testing.T) {
	g := newRig(t, tenant("ns", "acme", t0, nil))
	g.db.failNext = errors.New("connection refused")
	if _, err := g.reconcile("ns", "acme"); err == nil {
		t.Fatal("a failed registration must be returned so controller-runtime retries with backoff")
	}
	s, ok := g.secret("ns", "acme-api-key")
	if !ok {
		t.Fatal("the Secret must exist already: it is written before the registration")
	}
	first := keyOf(s)
	g.wantCond(g.tenant("ns", "acme"), v1.ConditionReady, metav1.ConditionFalse, v1.ReasonProvisioningFailed)

	g.mustReconcile("ns", "acme")
	if row, ok := g.db.keys[first]; !ok || row.revoked {
		t.Fatalf("the key that was in the Secret was not registered on the retry (keys: %v)", g.db.keys)
	}
	if len(g.db.keys) != 1 {
		t.Fatalf("%d keys registered, want exactly the Secret's one", len(g.db.keys))
	}
	g.wantCond(g.tenant("ns", "acme"), v1.ConditionReady, metav1.ConditionTrue, "")
}

func TestDeletingTheSecretRotatesTheKey(t *testing.T) {
	g := newRig(t, tenant("ns", "acme", t0, nil))
	g.mustReconcile("ns", "acme")
	s, _ := g.secret("ns", "acme-api-key")
	old := string(s.Data[SecretKey])

	if err := g.c.Delete(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	g.mustReconcile("ns", "acme")
	s2, ok := g.secret("ns", "acme-api-key")
	if !ok {
		t.Fatal("Secret was not recreated")
	}
	fresh := string(s2.Data[SecretKey])
	if fresh == old {
		t.Fatal("rotation produced the same key")
	}
	if g.db.keys[old].revoked != true || g.db.keys[fresh].revoked {
		t.Fatalf("old revoked=%v new revoked=%v: the old key must stop working and the new one work", g.db.keys[old].revoked, g.db.keys[fresh].revoked)
	}
	if got := g.db.activeKeys("acme"); len(got) != 1 || got[0] != fresh {
		t.Fatalf("active keys = %v, want only the new one", got)
	}
}

// drainEvents returns what the recorder holds, without blocking.
func (g *rig) drainEvents() []string {
	var out []string
	for {
		select {
		case e := <-g.r.Recorder.(*events.FakeRecorder).Events:
			out = append(out, e)
		default:
			return out
		}
	}
}

func TestRotationGracePeriodKeepsTheOldKeyUntilItsWindowEnds(t *testing.T) {
	g := newRig(t, tenant("ns", "acme", t0, func(t *v1.Tenant) {
		t.Spec.RotationGracePeriod = &metav1.Duration{Duration: 10 * time.Minute}
	}))
	g.db.nextIn = 20 * time.Second
	g.mustReconcile("ns", "acme")
	s, _ := g.secret("ns", "acme-api-key")
	old := keyOf(s)
	if err := g.c.Delete(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	g.drainEvents()

	res, err := g.reconcile("ns", "acme")
	if err != nil {
		t.Fatal(err)
	}
	s2, _ := g.secret("ns", "acme-api-key")
	fresh := keyOf(s2)
	if fresh == old || len(g.db.activeKeys("acme")) != 2 || g.db.keys[old].revoked {
		t.Fatalf("inside the window both keys must work: old revoked=%v, active=%v", g.db.keys[old].revoked, g.db.activeKeys("acme"))
	}
	if last := g.db.graces[len(g.db.graces)-1]; last != 10*time.Minute {
		t.Fatalf("the provisioner was given grace %s, want the spec's 10m", last)
	}
	if got := g.tenant("ns", "acme").Status.RetiringKeys; got != 1 {
		t.Fatalf("status.retiringKeys = %d, want 1", got)
	}
	// Due in 20 s, which is sooner than the 1 min resync: come back right after the deadline, not a resync later.
	if res.RequeueAfter != 21*time.Second {
		t.Fatalf("requeue after %s, want 21s (the next key's deadline plus a second)", res.RequeueAfter)
	}
	announced := 0
	for _, e := range g.drainEvents() {
		if strings.Contains(e, "keep working") {
			announced++
		}
	}
	if announced != 1 {
		t.Fatalf("%d events announce the grace period, want exactly 1", announced)
	}

	// A pass in which nothing changed says nothing and writes nothing.
	rv := g.tenant("ns", "acme").ResourceVersion
	g.mustReconcile("ns", "acme")
	if g.tenant("ns", "acme").ResourceVersion != rv || len(g.drainEvents()) != 0 {
		t.Fatal("a repeat pass inside the window wrote status or repeated the event")
	}

	// The window ends: the old key is revoked, the count drops, the requeue is the plain resync again.
	g.db.graceElapsed = true
	res, err = g.reconcile("ns", "acme")
	if err != nil {
		t.Fatal(err)
	}
	if !g.db.keys[old].revoked || g.db.keys[fresh].revoked || g.tenant("ns", "acme").Status.RetiringKeys != 0 {
		t.Fatal("after the window the old key must be revoked, the new one active and retiringKeys 0")
	}
	if res.RequeueAfter != time.Minute {
		t.Fatalf("requeue after %s, want the 1m resync once nothing is pending", res.RequeueAfter)
	}
}

func TestRotationGracePeriodOutOfRangeIsAnInvalidSpec(t *testing.T) {
	for _, d := range []time.Duration{-time.Minute, 169 * time.Hour} {
		g := newRig(t, tenant("ns", "acme", t0, func(t *v1.Tenant) {
			t.Spec.RotationGracePeriod = &metav1.Duration{Duration: d}
		}))
		g.mustReconcile("ns", "acme")
		g.wantCond(g.tenant("ns", "acme"), v1.ConditionReady, metav1.ConditionFalse, v1.ReasonInvalidSpec)
		if len(g.db.keys) != 0 {
			t.Fatalf("grace %s: a tenant with an invalid spec got a key", d)
		}
	}
}

func TestRotationLeavesKeysMadeByHandAlone(t *testing.T) {
	g := newRig(t, tenant("ns", "acme", t0, nil))
	g.db.keys["js_made-with-jobctl"] = keyRow{tenant: "acme", name: "ci-pipeline"}
	g.mustReconcile("ns", "acme")
	s, _ := g.secret("ns", "acme-api-key")
	_ = g.c.Delete(context.Background(), s)
	g.mustReconcile("ns", "acme")
	if g.db.keys["js_made-with-jobctl"].revoked {
		t.Fatal("rotation revoked a key the operator did not create")
	}
}

func TestForeignSecretIsNeverAdoptedOrOverwritten(t *testing.T) {
	foreign := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "acme-api-key"},
		Data: map[string][]byte{SecretKey: []byte("js_someone-elses-key-material-xx")}}
	g := newRig(t, tenant("ns", "acme", t0, nil), foreign)
	g.mustReconcile("ns", "acme")

	g.wantCond(g.tenant("ns", "acme"), v1.ConditionReady, metav1.ConditionFalse, v1.ReasonSecretConflict)
	if len(g.db.keys) != 0 {
		t.Fatalf("registered %v from a Secret this Tenant does not own", g.db.keys)
	}
	s, _ := g.secret("ns", "acme-api-key")
	if string(s.Data[SecretKey]) != "js_someone-elses-key-material-xx" {
		t.Fatal("a foreign Secret was overwritten")
	}
}

func TestUnusableSecretContentIsReportedNotReplaced(t *testing.T) {
	g := newRig(t, tenant("ns", "acme", t0, nil))
	g.mustReconcile("ns", "acme")
	s, _ := g.secret("ns", "acme-api-key")
	s.Data = map[string][]byte{SecretKey: []byte("garbage")}
	if err := g.c.Update(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	g.mustReconcile("ns", "acme")
	g.wantCond(g.tenant("ns", "acme"), v1.ConditionReady, metav1.ConditionFalse, v1.ReasonInvalidSecret)
}

func TestRevokedKeyIsNotResurrected(t *testing.T) {
	g := newRig(t, tenant("ns", "acme", t0, nil))
	g.mustReconcile("ns", "acme")
	s, _ := g.secret("ns", "acme-api-key")
	key := string(s.Data[SecretKey])
	row := g.db.keys[key]
	row.revoked = true // someone ran a manual revoke
	g.db.keys[key] = row

	g.mustReconcile("ns", "acme")
	g.wantCond(g.tenant("ns", "acme"), v1.ConditionReady, metav1.ConditionFalse, v1.ReasonKeyRevoked)
	if !g.db.keys[key].revoked {
		t.Fatal("the operator un-revoked a key")
	}
}

func TestTwoTenantsCannotShareATenantID(t *testing.T) {
	older := tenant("team-a", "acme", t0, func(t *v1.Tenant) { t.Spec.TenantID = "acme" })
	newer := tenant("team-b", "acme-copy", t0.Add(time.Hour), func(t *v1.Tenant) { t.Spec.TenantID = "acme"; withLimits(t) })
	g := newRig(t, older, newer)

	g.mustReconcile("team-b", "acme-copy") // the loser reconciles first: it must still lose
	g.mustReconcile("team-a", "acme")

	g.wantCond(g.tenant("team-b", "acme-copy"), v1.ConditionReady, metav1.ConditionFalse, v1.ReasonConflict)
	g.wantCond(g.tenant("team-a", "acme"), v1.ConditionReady, metav1.ConditionTrue, "")
	if _, ok := g.secret("team-b", "acme-copy-api-key"); ok {
		t.Fatal("the loser created a key Secret")
	}
	if len(g.db.limits["acme"]) != 0 {
		t.Fatalf("the loser's limits were applied: %v", g.db.limits)
	}

	// Deleting the loser must not touch the winner's keys or limits.
	if err := g.c.Delete(context.Background(), g.tenant("team-b", "acme-copy")); err != nil {
		t.Fatal(err)
	}
	g.mustReconcile("team-b", "acme-copy")
	if g.db.deprovCnt["acme"] != 0 || len(g.db.activeKeys("acme")) != 1 {
		t.Fatalf("deleting the conflict loser deprovisioned the owner (deprovision calls %d, active keys %v)", g.db.deprovCnt["acme"], g.db.activeKeys("acme"))
	}
}

func TestLoserTakesOverWhenTheOwnerIsGone(t *testing.T) {
	older := tenant("team-a", "acme", t0, func(t *v1.Tenant) { t.Spec.TenantID = "acme" })
	newer := tenant("team-b", "acme2", t0.Add(time.Hour), func(t *v1.Tenant) { t.Spec.TenantID = "acme" })
	g := newRig(t, older, newer)
	g.mustReconcile("team-a", "acme")
	g.mustReconcile("team-b", "acme2")
	g.wantCond(g.tenant("team-b", "acme2"), v1.ConditionReady, metav1.ConditionFalse, v1.ReasonConflict)

	_ = g.c.Delete(context.Background(), g.tenant("team-a", "acme"))
	g.mustReconcile("team-a", "acme") // owner cleans up and goes
	g.mustReconcile("team-b", "acme2")
	g.wantCond(g.tenant("team-b", "acme2"), v1.ConditionReady, metav1.ConditionTrue, "")
	if got := g.db.activeKeys("acme"); len(got) != 1 {
		t.Fatalf("active keys after takeover = %v, want the new owner's one", got)
	}
}

func TestDeleteRevokesByDefault(t *testing.T) {
	g := newRig(t, tenant("ns", "acme", t0, withLimits))
	g.mustReconcile("ns", "acme")
	if err := g.c.Delete(context.Background(), g.tenant("ns", "acme")); err != nil {
		t.Fatal(err)
	}
	g.mustReconcile("ns", "acme")

	if g.db.deprovCnt["acme"] != 1 || len(g.db.activeKeys("acme")) != 0 || len(g.db.limits["acme"]) != 0 {
		t.Fatalf("deprovision calls %d, active keys %v, limits %v", g.db.deprovCnt["acme"], g.db.activeKeys("acme"), g.db.limits["acme"])
	}
	if _, ok := g.secret("ns", "acme-api-key"); ok {
		t.Fatal("key Secret survived the delete")
	}
	var list v1.TenantList
	if err := g.c.List(context.Background(), &list); err != nil || len(list.Items) != 0 {
		t.Fatalf("tenant still present after cleanup: %v %v", list.Items, err)
	}
}

func TestDeleteWithRetainLeavesEverything(t *testing.T) {
	g := newRig(t, tenant("ns", "acme", t0, func(t *v1.Tenant) { t.Spec.DeletionPolicy = v1.DeletionRetain; withLimits(t) }))
	g.mustReconcile("ns", "acme")
	_ = g.c.Delete(context.Background(), g.tenant("ns", "acme"))
	g.mustReconcile("ns", "acme")

	if g.db.deprovCnt["acme"] != 0 || len(g.db.activeKeys("acme")) != 1 || len(g.db.limits["acme"]) != 2 {
		t.Fatal("Retain still changed the scheduler's data")
	}
	if _, ok := g.secret("ns", "acme-api-key"); !ok {
		t.Fatal("Retain deleted the Secret, which would make the retained key unusable")
	}
	var list v1.TenantList
	_ = g.c.List(context.Background(), &list)
	if len(list.Items) != 0 {
		t.Fatal("finalizer was not removed")
	}
}

func TestDeleteDoesNotRemoveASecretItDidNotCreate(t *testing.T) {
	g := newRig(t, tenant("ns", "acme", t0, nil))
	g.mustReconcile("ns", "acme")
	s, _ := g.secret("ns", "acme-api-key")
	s.Labels = nil // someone relabelled it: it is no longer provably ours
	if err := g.c.Update(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	_ = g.c.Delete(context.Background(), g.tenant("ns", "acme"))
	g.mustReconcile("ns", "acme")
	if _, ok := g.secret("ns", "acme-api-key"); !ok {
		t.Fatal("deleted a Secret that does not carry this Tenant's label")
	}
}

func TestChangingTheTenantIDIsRejected(t *testing.T) {
	g := newRig(t, tenant("ns", "acme", t0, nil))
	g.mustReconcile("ns", "acme")
	cur := g.tenant("ns", "acme")
	cur.Spec.TenantID = "somebody-else" // "omitted, then set": the CRD's immutability rule cannot see this
	if err := g.c.Update(context.Background(), cur); err != nil {
		t.Fatal(err)
	}
	g.mustReconcile("ns", "acme")
	g.wantCond(g.tenant("ns", "acme"), v1.ConditionReady, metav1.ConditionFalse, v1.ReasonInvalidSpec)
	if len(g.db.activeKeys("somebody-else")) != 0 {
		t.Fatal("provisioned a key for the new id")
	}
}

func TestRemovingALimitFromTheSpecRemovesTheRule(t *testing.T) {
	g := newRig(t, tenant("ns", "acme", t0, withLimits))
	g.mustReconcile("ns", "acme")
	cur := g.tenant("ns", "acme")
	cur.Spec.Limits = cur.Spec.Limits[:1]
	cur.Generation = 2
	if err := g.c.Update(context.Background(), cur); err != nil {
		t.Fatal(err)
	}
	g.mustReconcile("ns", "acme")
	if _, ok := g.db.limits["acme"]["email"]; ok || len(g.db.limits["acme"]) != 1 {
		t.Fatalf("limits = %v, want only the default queue", g.db.limits["acme"])
	}
	if got := g.tenant("ns", "acme"); got.Status.AppliedLimits != 1 || got.Status.ObservedGeneration != 2 {
		t.Fatalf("status = %+v", got.Status)
	}
}

func TestZeroRateIsAnInvalidSpec(t *testing.T) {
	zero := resource.MustParse("0")
	g := newRig(t, tenant("ns", "acme", t0, func(t *v1.Tenant) {
		t.Spec.Limits = []v1.QueueLimit{{Queue: "q", RatePerSecond: &zero}}
	}))
	g.mustReconcile("ns", "acme")
	g.wantCond(g.tenant("ns", "acme"), v1.ConditionReady, metav1.ConditionFalse, v1.ReasonInvalidSpec)
	if len(g.db.keys) != 0 {
		t.Fatal("a tenant with an invalid spec got a key")
	}
}

func TestPeersMapsToOtherTenantsWithTheSameID(t *testing.T) {
	a := tenant("a", "x", t0, func(t *v1.Tenant) { t.Spec.TenantID = "same" })
	b := tenant("b", "y", t0, func(t *v1.Tenant) { t.Spec.TenantID = "same" })
	c := tenant("c", "z", t0, nil)
	g := newRig(t, a, b, c)
	reqs := g.r.peers(context.Background(), a)
	if len(reqs) != 1 || reqs[0].Namespace != "b" || reqs[0].Name != "y" {
		t.Fatalf("peers = %v, want only b/y", reqs)
	}
}

func TestMissingTenantIsNotAnError(t *testing.T) {
	g := newRig(t)
	if res, err := g.reconcile("ns", "gone"); err != nil || res.RequeueAfter != 0 {
		t.Fatalf("res=%v err=%v", res, err)
	}
}
