// Package controller reconciles Tenant resources against the job scheduler's database.
package controller

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/vasistamagam/distributed-jobscheduler/operator/api/v1alpha1"
	"github.com/vasistamagam/distributed-jobscheduler/operator/internal/provision"
)

const (
	// Finalizer makes Kubernetes wait for the operator before it forgets a Tenant, so the scheduler-side cleanup runs
	// even if the delete arrives while the operator is down.
	Finalizer = "jobscheduler.dev/tenant-cleanup"

	// SecretKey is the data key of the API key inside the Secret.
	SecretKey = "apiKey"
	// SecretOwnerLabel marks a Secret this operator created for a Tenant (value: the Tenant's UID). A Secret without it
	// is never adopted or overwritten: it could hold anyone's key.
	SecretOwnerLabel = "jobscheduler.dev/tenant-uid"

	// IndexTenantID is the cache index over the effective tenant id, used to find Tenants that claim the same id.
	IndexTenantID = ".spec.effectiveTenantID"

	// DefaultResync is how often a converged Tenant is re-checked, to undo changes made behind the operator's back
	// (a limit edited with jobctl, a key revoked by hand).
	DefaultResync = 10 * time.Minute
)

// Provisioner is what the controller needs from the scheduler's side. It is defined here, by its consumer, so the
// controller can be tested without a database. provision.Postgres is the real one.
type Provisioner interface {
	RegisterKey(ctx context.Context, tenantID, name, key string) error
	RetireSupersededKeys(ctx context.Context, tenantID, name, key string, grace time.Duration) (provision.Retirement, error)
	SyncLimits(ctx context.Context, tenantID string, desired []provision.Limit) (provision.SyncResult, error)
	Deprovision(ctx context.Context, tenantID string) error
}

// KeyGenerator mints API keys; injected so tests are deterministic.
type KeyGenerator func() (string, error)

// TenantReconciler reconciles Tenant resources.
type TenantReconciler struct {
	client.Client
	// Secrets reads Secrets straight from the API server. Reading through the cache would start an informer, and so
	// need cluster-wide list and watch on every Secret; the operator only needs get, create and delete on its own.
	Secrets     client.Reader
	Provisioner Provisioner
	NewKey      KeyGenerator
	Recorder    events.EventRecorder
	Resync      time.Duration
}

// SetupWithManager registers the controller. It also indexes Tenants by effective tenant id and re-queues a
// Tenant's peers (same id) whenever one changes, so a Tenant that lost a conflict is retried when the owner goes away.
func (r *TenantReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &v1.Tenant{}, IndexTenantID,
		func(o client.Object) []string { return []string{o.(*v1.Tenant).EffectiveTenantID()} }); err != nil {
		return err
	}
	if r.Recorder == nil {
		r.Recorder = mgr.GetEventRecorder("tenant-controller")
	}
	if r.Secrets == nil {
		r.Secrets = mgr.GetAPIReader()
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1.Tenant{}).
		Watches(&v1.Tenant{}, handler.EnqueueRequestsFromMapFunc(r.peers)).
		Named("tenant").
		Complete(r)
}

// peers maps a Tenant event to the other Tenants with the same effective tenant id.
func (r *TenantReconciler) peers(ctx context.Context, o client.Object) []reconcile.Request {
	t, ok := o.(*v1.Tenant)
	if !ok {
		return nil
	}
	var list v1.TenantList
	if err := r.List(ctx, &list, client.MatchingFields{IndexTenantID: t.EffectiveTenantID()}); err != nil {
		return nil
	}
	var out []reconcile.Request
	for _, p := range list.Items {
		if p.UID != t.UID {
			out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: p.Namespace, Name: p.Name}})
		}
	}
	return out
}

// Reconcile moves one Tenant toward its spec. It is level-triggered and idempotent: it never assumes what a previous
// run finished, so a crash between any two steps is repaired by the next run.
//
// Order matters:
//  1. finalizer first, so no external side effect can happen to a Tenant that Kubernetes could forget;
//  2. the Secret (and so the plaintext key) BEFORE the database registration, because the database keeps only the
//     key's hash: registering first and crashing would lose the key for good;
//  3. limits last: they do not depend on the key.
func (r *TenantReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var t v1.Tenant
	if err := r.Get(ctx, req.NamespacedName, &t); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !t.DeletionTimestamp.IsZero() {
		return r.finalize(ctx, &t)
	}
	if controllerutil.AddFinalizer(&t, Finalizer) {
		if err := r.Update(ctx, &t); err != nil {
			return ctrl.Result{}, err
		}
	}

	id := t.EffectiveTenantID()
	st := t.Status.DeepCopy()
	st.ObservedGeneration = t.Generation

	// The tenant id never changes: that would orphan the old id's keys and limits. A CEL rule blocks editing a set
	// value; this also catches "omitted, then set to something other than the name".
	if st.TenantID != "" && st.TenantID != id {
		msg := fmt.Sprintf("tenantId changed from %q to %q; create a new Tenant instead", st.TenantID, id)
		return r.terminal(ctx, &t, st, v1.ReasonInvalidSpec, msg)
	}
	st.TenantID = id
	st.KeySecretName = t.EffectiveKeySecretName()

	owner, err := r.owner(ctx, &t)
	if err != nil {
		return ctrl.Result{}, err
	}
	if owner != nil && owner.UID != t.UID {
		msg := fmt.Sprintf("tenantId %q is already owned by Tenant %s/%s", id, owner.Namespace, owner.Name)
		return r.terminal(ctx, &t, st, v1.ReasonConflict, msg)
	}

	desired, err := desiredLimits(t.Spec.Limits)
	if err != nil {
		return r.terminal(ctx, &t, st, v1.ReasonInvalidSpec, err.Error())
	}
	grace := t.EffectiveRotationGrace()
	if grace < 0 || grace > v1.MaxRotationGracePeriod {
		return r.terminal(ctx, &t, st, v1.ReasonInvalidSpec,
			fmt.Sprintf("rotationGracePeriod %s must be between 0s and %s", grace, v1.MaxRotationGracePeriod))
	}

	key, res, err := r.ensureKeySecret(ctx, &t)
	if err != nil {
		return r.fail(ctx, &t, st, v1.ConditionKeyReady, v1.ReasonProvisioningFailed, err)
	}
	if res.reason != "" { // a condition the user must fix (foreign Secret, empty Secret)
		return r.terminal(ctx, &t, st, res.reason, res.message)
	}

	keyName := keyName(&t)
	if err := r.Provisioner.RegisterKey(ctx, id, keyName, key); err != nil {
		switch {
		case errors.Is(err, provision.ErrKeyRevoked):
			return r.terminal(ctx, &t, st, v1.ReasonKeyRevoked,
				"the scheduler has this API key marked revoked; delete the Secret to mint a new one")
		case errors.Is(err, provision.ErrKeyForeign):
			return r.terminal(ctx, &t, st, v1.ReasonKeyForeign, "the key in the Secret is registered to another tenant")
		}
		return r.fail(ctx, &t, st, v1.ConditionKeyReady, v1.ReasonProvisioningFailed, err)
	}
	// The new key is registered; only now may the ones it replaces stop working (rotation), each after its grace
	// period. The database clock decides when that is, and says how long until the next one is due.
	ret, err := r.Provisioner.RetireSupersededKeys(ctx, id, keyName, key, grace)
	if err != nil {
		return r.fail(ctx, &t, st, v1.ConditionKeyReady, v1.ReasonProvisioningFailed, err)
	}
	if ret.Revoked > 0 {
		r.Recorder.Eventf(&t, nil, corev1.EventTypeNormal, "KeyRotated", "Rotate", "revoked %d superseded API key(s)", ret.Revoked)
	}
	// Announce a grace period once (when the count of keys still working changes), not on every resync.
	if ret.Pending > 0 && int32(ret.Pending) != st.RetiringKeys {
		r.Recorder.Eventf(&t, nil, corev1.EventTypeNormal, "KeyRotated", "Rotate",
			"%d superseded API key(s) keep working until their %s grace period ends (the next in about %s)",
			ret.Pending, grace, ret.NextIn.Round(time.Second))
	}
	st.RetiringKeys = int32(ret.Pending)

	sync, err := r.Provisioner.SyncLimits(ctx, id, desired)
	if err != nil {
		if errors.Is(err, provision.ErrInvalidLimit) {
			return r.terminal(ctx, &t, st, v1.ReasonInvalidSpec, err.Error())
		}
		return r.fail(ctx, &t, st, v1.ConditionLimitsSynced, v1.ReasonProvisioningFailed, err)
	}
	if sync.Changed > 0 {
		r.Recorder.Eventf(&t, nil, corev1.EventTypeNormal, "LimitsSynced", "Sync", "changed %d limit rule(s)", sync.Changed)
	}

	st.AppliedLimits = int32(sync.Total)
	setCond(st, t.Generation, v1.ConditionKeyReady, metav1.ConditionTrue, v1.ReasonProvisioned, "API key is registered")
	setCond(st, t.Generation, v1.ConditionLimitsSynced, metav1.ConditionTrue, v1.ReasonProvisioned,
		fmt.Sprintf("%d limit rule(s) in place", sync.Total))
	setCond(st, t.Generation, v1.ConditionReady, metav1.ConditionTrue, v1.ReasonProvisioned, "tenant is provisioned")
	if err := r.updateStatus(ctx, &t, st); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: r.requeueAfter(ret)}, nil
}

// requeueAfter is the normal resync, or sooner when a superseded key is due to be revoked before then (plus a second,
// so the database clock is certainly past the deadline when the reconcile runs).
func (r *TenantReconciler) requeueAfter(ret provision.Retirement) time.Duration {
	d := r.resync()
	if ret.Pending > 0 && ret.NextIn+time.Second < d {
		d = ret.NextIn + time.Second
	}
	return d
}

func (r *TenantReconciler) resync() time.Duration {
	if r.Resync > 0 {
		return r.Resync
	}
	return DefaultResync
}

// keyName is the label the scheduler's api_keys.name carries for keys this operator registers. Rotation revokes only
// keys with this exact name, never keys an operator-at-a-terminal made with jobctl.
func keyName(t *v1.Tenant) string { return "k8s/" + t.Namespace + "/" + t.Name }

// owner returns the Tenant that owns t's tenant id: the oldest claimant (ties: namespace/name order). Deleting
// Tenants still count, so a newcomer cannot take an id over while the previous owner's cleanup is running.
func (r *TenantReconciler) owner(ctx context.Context, t *v1.Tenant) (*v1.Tenant, error) {
	var list v1.TenantList
	if err := r.List(ctx, &list, client.MatchingFields{IndexTenantID: t.EffectiveTenantID()}); err != nil {
		return nil, err
	}
	if len(list.Items) == 0 {
		return t, nil // not in the cache yet: treat as the only claimant
	}
	items := list.Items
	sort.Slice(items, func(i, j int) bool {
		a, b := items[i], items[j]
		if !a.CreationTimestamp.Equal(&b.CreationTimestamp) {
			return a.CreationTimestamp.Before(&b.CreationTimestamp)
		}
		return a.Namespace+"/"+a.Name < b.Namespace+"/"+b.Name
	})
	return &items[0], nil
}

type secretResult struct{ reason, message string }

// ensureKeySecret returns the tenant's API key, creating the Secret with a fresh key if it does not exist. A Secret it
// did not create, or one without a usable key, is reported and left alone.
func (r *TenantReconciler) ensureKeySecret(ctx context.Context, t *v1.Tenant) (string, secretResult, error) {
	name := types.NamespacedName{Namespace: t.Namespace, Name: t.EffectiveKeySecretName()}
	var s corev1.Secret
	err := r.Secrets.Get(ctx, name, &s)
	switch {
	case apierrors.IsNotFound(err):
		key, err := r.NewKey()
		if err != nil {
			return "", secretResult{}, err
		}
		s = corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: name.Namespace, Name: name.Name,
				Labels: map[string]string{SecretOwnerLabel: string(t.UID)}},
			Type: corev1.SecretTypeOpaque,
			Data: map[string][]byte{SecretKey: []byte(key)},
		}
		if err := r.Create(ctx, &s); err != nil {
			// Lost a race with a concurrent reconcile or a user: the next run reads what exists.
			return "", secretResult{}, err
		}
		r.Recorder.Eventf(t, nil, corev1.EventTypeNormal, "KeyCreated", "Create", "created Secret %s with a new API key", name.Name)
		return key, secretResult{}, nil
	case err != nil:
		return "", secretResult{}, err
	}
	if s.Labels[SecretOwnerLabel] != string(t.UID) {
		return "", secretResult{v1.ReasonSecretConflict,
			fmt.Sprintf("Secret %q exists and was not created by this Tenant; refusing to use or overwrite it", name.Name)}, nil
	}
	key := strings.TrimSpace(string(s.Data[SecretKey]))
	if !strings.HasPrefix(key, "js_") || len(key) < 20 {
		return "", secretResult{v1.ReasonInvalidSecret,
			fmt.Sprintf("Secret %q has no usable %q entry; delete the Secret to mint a new key", name.Name, SecretKey)}, nil
	}
	return key, secretResult{}, nil
}

// finalize runs the scheduler-side cleanup, then lets Kubernetes forget the Tenant. Only the owner of a tenant id
// cleans up: a Tenant that lost a conflict never provisioned anything and must not revoke the winner's keys.
func (r *TenantReconciler) finalize(ctx context.Context, t *v1.Tenant) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(t, Finalizer) {
		return ctrl.Result{}, nil
	}
	if t.EffectiveDeletionPolicy() == v1.DeletionRevoke {
		owner, err := r.owner(ctx, t)
		if err != nil {
			return ctrl.Result{}, err
		}
		if owner == nil || owner.UID == t.UID {
			if err := r.Provisioner.Deprovision(ctx, t.EffectiveTenantID()); err != nil {
				return ctrl.Result{}, fmt.Errorf("deprovision tenant %q: %w", t.EffectiveTenantID(), err)
			}
			if err := r.deleteOwnedSecret(ctx, t); err != nil {
				return ctrl.Result{}, err
			}
		}
	}
	controllerutil.RemoveFinalizer(t, Finalizer)
	return ctrl.Result{}, client.IgnoreNotFound(r.Update(ctx, t))
}

// deleteOwnedSecret deletes the key Secret, but only if this Tenant created it.
func (r *TenantReconciler) deleteOwnedSecret(ctx context.Context, t *v1.Tenant) error {
	var s corev1.Secret
	err := r.Secrets.Get(ctx, types.NamespacedName{Namespace: t.Namespace, Name: t.EffectiveKeySecretName()}, &s)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if s.Labels[SecretOwnerLabel] != string(t.UID) {
		return nil
	}
	return client.IgnoreNotFound(r.Delete(ctx, &s))
}

// desiredLimits converts the spec's rules into the provisioner's form.
func desiredLimits(in []v1.QueueLimit) ([]provision.Limit, error) {
	out := make([]provision.Limit, 0, len(in))
	for _, l := range in {
		d := provision.Limit{Queue: l.Queue}
		if l.MaxRunning != nil {
			v := int(*l.MaxRunning)
			d.MaxRunning = &v
		}
		if l.Burst != nil {
			v := int(*l.Burst)
			d.Burst = &v
		}
		if l.MaxBacklog != nil {
			v := int(*l.MaxBacklog)
			d.MaxBacklog = &v
		}
		if l.RatePerSecond != nil {
			f := float64(l.RatePerSecond.MilliValue()) / 1000
			if f <= 0 {
				return nil, fmt.Errorf("queue %q: ratePerSecond must be greater than 0", l.Queue)
			}
			d.RatePerSecond = &f
		}
		out = append(out, d)
	}
	return out, nil
}

// terminal records a condition the user has to fix. It returns no error: retrying with backoff cannot help, and the
// resource's own change (or its peers') triggers the next reconcile.
func (r *TenantReconciler) terminal(ctx context.Context, t *v1.Tenant, st *v1.TenantStatus, reason, msg string) (ctrl.Result, error) {
	cond := v1.ConditionKeyReady
	if reason == v1.ReasonInvalidSpec || reason == v1.ReasonConflict {
		cond = v1.ConditionReady
	}
	setCond(st, t.Generation, cond, metav1.ConditionFalse, reason, msg)
	setCond(st, t.Generation, v1.ConditionReady, metav1.ConditionFalse, reason, msg)
	r.Recorder.Eventf(t, nil, corev1.EventTypeWarning, reason, "Reconcile", "%s", msg)
	if err := r.updateStatus(ctx, t, st); err != nil {
		return ctrl.Result{}, err
	}
	// A conflict or a broken Secret can be fixed outside this object's own events; look again after a while.
	return ctrl.Result{RequeueAfter: r.resync()}, nil
}

// fail records a transient failure and returns the error so controller-runtime retries with exponential backoff.
func (r *TenantReconciler) fail(ctx context.Context, t *v1.Tenant, st *v1.TenantStatus, cond, reason string, cause error) (ctrl.Result, error) {
	setCond(st, t.Generation, cond, metav1.ConditionFalse, reason, cause.Error())
	setCond(st, t.Generation, v1.ConditionReady, metav1.ConditionFalse, reason, cause.Error())
	_ = r.updateStatus(ctx, t, st) // best effort: the reconcile error below is what matters
	return ctrl.Result{}, cause
}

// updateStatus writes status only when it changed, so a steady-state reconcile makes no API write.
func (r *TenantReconciler) updateStatus(ctx context.Context, t *v1.Tenant, st *v1.TenantStatus) error {
	if equality.Semantic.DeepEqual(t.Status, *st) {
		return nil
	}
	t.Status = *st
	return r.Status().Update(ctx, t)
}

func setCond(st *v1.TenantStatus, gen int64, typ string, status metav1.ConditionStatus, reason, msg string) {
	meta.SetStatusCondition(&st.Conditions, metav1.Condition{Type: typ, Status: status, Reason: reason, Message: msg, ObservedGeneration: gen})
}
