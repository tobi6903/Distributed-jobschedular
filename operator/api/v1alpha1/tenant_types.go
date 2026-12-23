package v1alpha1

import (
	"time"

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Condition types reported in Tenant.status.conditions.
const (
	// ConditionReady is true when the API key exists and is registered and the limits match the spec.
	ConditionReady = "Ready"
	// ConditionKeyReady is true when the key Secret exists and its key is registered and active in the scheduler.
	ConditionKeyReady = "KeyReady"
	// ConditionLimitsSynced is true when the scheduler's limit rules for this tenant equal spec.limits.
	ConditionLimitsSynced = "LimitsSynced"
)

// Condition reasons.
const (
	ReasonProvisioned        = "Provisioned"
	ReasonConflict           = "TenantIDConflict" // another Tenant owns this tenantId
	ReasonSecretConflict     = "SecretNotOwned"   // the key Secret exists but this Tenant did not create it
	ReasonInvalidSecret      = "InvalidSecret"    // the key Secret has no usable key
	ReasonKeyRevoked         = "KeyRevoked"       // the scheduler has this key marked revoked (not resurrected)
	ReasonKeyForeign         = "KeyBelongsToAnotherTenant"
	ReasonInvalidSpec        = "InvalidSpec"
	ReasonProvisioningFailed = "ProvisioningFailed" // the database was unreachable or refused; retried with backoff
	ReasonWaitingForOwner    = "WaitingForOwner"
)

// DeletionPolicy says what deleting the Tenant does to the scheduler's data.
// +kubebuilder:validation:Enum=Revoke;Retain
type DeletionPolicy string

const (
	// DeletionRevoke revokes every API key of the tenant, removes its limit rules and deletes the key Secret.
	DeletionRevoke DeletionPolicy = "Revoke"
	// DeletionRetain leaves the keys, limits and Secret as they are (an accidental delete or a GitOps prune is then harmless).
	DeletionRetain DeletionPolicy = "Retain"
)

// QueueLimit is the rule for this tenant on one queue; it maps to one row of the scheduler's queue_limits table.
// A field left out means "not limited" on that dimension.
//
// +kubebuilder:validation:XValidation:rule="has(self.maxRunning) || has(self.ratePerSecond) || has(self.maxBacklog)",message="set at least one of maxRunning, ratePerSecond, maxBacklog"
// +kubebuilder:validation:XValidation:rule="!has(self.burst) || has(self.ratePerSecond)",message="burst needs ratePerSecond"
type QueueLimit struct {
	// Queue the rule applies to.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Queue string `json:"queue"`
	// MaxRunning caps how many of this tenant's jobs run at once on the queue.
	// +kubebuilder:validation:Minimum=1
	// +optional
	MaxRunning *int32 `json:"maxRunning,omitempty"`
	// RatePerSecond is the dispatch rate (token bucket refill), as a Kubernetes quantity so fractions work: "50", "500m".
	// +optional
	RatePerSecond *resource.Quantity `json:"ratePerSecond,omitempty"`
	// Burst is the token bucket size. Defaults to ceil(ratePerSecond).
	// +kubebuilder:validation:Minimum=1
	// +optional
	Burst *int32 `json:"burst,omitempty"`
	// MaxBacklog makes the API answer 429 once this many of the tenant's jobs are waiting on the queue.
	// +kubebuilder:validation:Minimum=1
	// +optional
	MaxBacklog *int32 `json:"maxBacklog,omitempty"`
}

// TenantSpec is the desired state of one scheduler tenant.
type TenantSpec struct {
	// TenantID is the id the scheduler knows this tenant by (the tenant_id on its jobs). Defaults to metadata.name.
	// It cannot change: renaming would orphan the tenant's jobs and keys.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="tenantId is immutable"
	// +optional
	TenantID string `json:"tenantId,omitempty"`

	// KeySecretName is the Secret (in this namespace) that receives the tenant's API key under the data key "apiKey".
	// Defaults to <metadata.name>-api-key. Delete the Secret to rotate the key.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	KeySecretName string `json:"keySecretName,omitempty"`

	// DeletionPolicy defaults to Revoke.
	// +kubebuilder:default=Revoke
	// +optional
	DeletionPolicy DeletionPolicy `json:"deletionPolicy,omitempty"`

	// RotationGracePeriod keeps the previous API key working this long after a rotation (the Secret was deleted and a
	// new key minted), so consumers that still hold the old key have time to pick up the new one. Each old key gets
	// the period counted from the moment its replacement was registered. Omitted or 0: the old key is revoked in the
	// same reconcile (no overlap). At most 168h (7 days): a leaked key is valid until its window ends.
	// Note the old plaintext is gone from the cluster once the Secret is deleted; only a consumer that already has it
	// (an env var read at start, a cached copy) benefits.
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:MaxLength=32
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('0s') && duration(self) <= duration('168h')",message="rotationGracePeriod must be between 0s and 168h"
	// +optional
	RotationGracePeriod *metav1.Duration `json:"rotationGracePeriod,omitempty"`

	// Limits are the tenant's per-queue rules. The operator owns ALL of the tenant's rules: one added by hand with
	// jobctl is removed at the next reconcile.
	// +listType=map
	// +listMapKey=queue
	// +kubebuilder:validation:MaxItems=64
	// +optional
	Limits []QueueLimit `json:"limits,omitempty"`
}

// TenantStatus is what the operator observed.
type TenantStatus struct {
	// ObservedGeneration is the spec generation the conditions describe.
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// TenantID is the effective tenant id (spec.tenantId, or the name).
	TenantID string `json:"tenantId,omitempty"`
	// KeySecretName is the Secret holding the API key.
	KeySecretName string `json:"keySecretName,omitempty"`
	// AppliedLimits is how many limit rules the scheduler holds for the tenant.
	AppliedLimits int32 `json:"appliedLimits,omitempty"`
	// RetiringKeys is how many superseded API keys still work because their rotationGracePeriod has not run out.
	RetiringKeys int32 `json:"retiringKeys,omitempty"`
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// Tenant provisions one tenant of the job scheduler: an API key (delivered as a Secret) and its queue limits.
//
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=jstenant
// +kubebuilder:printcolumn:name="Tenant",type=string,JSONPath=`.status.tenantId`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Limits",type=integer,JSONPath=`.status.appliedLimits`
// +kubebuilder:printcolumn:name="Secret",type=string,JSONPath=`.status.keySecretName`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type Tenant struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   TenantSpec   `json:"spec,omitempty"`
	Status TenantStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// TenantList is a list of Tenants.
type TenantList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Tenant `json:"items"`
}

// EffectiveTenantID is the id the scheduler uses: spec.tenantId, or the resource name when it is empty.
func (t *Tenant) EffectiveTenantID() string {
	if t.Spec.TenantID != "" {
		return t.Spec.TenantID
	}
	return t.Name
}

// EffectiveKeySecretName is the Secret that holds the API key.
func (t *Tenant) EffectiveKeySecretName() string {
	if t.Spec.KeySecretName != "" {
		return t.Spec.KeySecretName
	}
	return t.Name + "-api-key"
}

// MaxRotationGracePeriod bounds spec.rotationGracePeriod (the CRD's CEL rule says the same; the controller re-checks
// because a Tenant could predate a CRD update).
const MaxRotationGracePeriod = 168 * time.Hour

// EffectiveRotationGrace is spec.rotationGracePeriod, or 0 (revoke the old key at once) when omitted.
func (t *Tenant) EffectiveRotationGrace() time.Duration {
	if t.Spec.RotationGracePeriod == nil {
		return 0
	}
	return t.Spec.RotationGracePeriod.Duration
}

// EffectiveDeletionPolicy defaults to Revoke.
func (t *Tenant) EffectiveDeletionPolicy() DeletionPolicy {
	if t.Spec.DeletionPolicy == "" {
		return DeletionRevoke
	}
	return t.Spec.DeletionPolicy
}
