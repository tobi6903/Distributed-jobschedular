# operator

The Tenant operator: a Kubernetes controller that turns a `Tenant` resource into what a scheduler tenant needs, an **API key** (delivered as a Secret) and **queue limits**. It is its own Go module so client-go and controller-runtime stay out of the service binaries. Design and decisions: [docs/DESIGN.md section 24](../docs/DESIGN.md#24-the-tenant-operator-a-kubernetes-controller). When a Tenant is not `Ready`: [docs/runbooks/tenant-operator.md](../docs/runbooks/tenant-operator.md).

```yaml
apiVersion: jobscheduler.dev/v1alpha1
kind: Tenant
metadata: {name: acme}
spec:
  # tenantId: acme              # defaults to the name; cannot change once set
  # keySecretName: acme-api-key # defaults to <name>-api-key
  # deletionPolicy: Revoke      # or Retain: leave keys, limits and the Secret when the Tenant is deleted
  limits:
    - {queue: default, maxRunning: 4, ratePerSecond: 500m}   # a quantity, so fractions work: 0.5 jobs/s
    - {queue: email, maxBacklog: 100}
```

```bash
kubectl apply -f tenant.yaml
kubectl get tenant                              # TENANT, READY, LIMITS, SECRET
kubectl get secret acme-api-key -o jsonpath='{.data.apiKey}' | base64 -d
kubectl delete secret acme-api-key              # rotate: new key registered, THEN the old one revoked
                                                # (or, with spec.rotationGracePeriod: 10m, revoked 10 minutes later)
```

## Layout

| Path | What |
|---|---|
| [api/v1alpha1/](api/v1alpha1) | the `Tenant` types, with the validation rules as markers (CEL: immutable `tenantId`, a limit must limit something, a burst needs a rate). `zz_generated.deepcopy.go` is generated |
| [internal/controller/](internal/controller) | `TenantReconciler`: finalizer, key Secret, registration, rotation, ownership, limits, status. Defines the `Provisioner` it needs (consumer-defined interface) |
| [internal/provision/](internal/provision) | `Postgres`: the real `Provisioner`, over the scheduler's own `queue.Store`; every method is idempotent |
| [cmd/operator/](cmd/operator) | flags, manager (leader election, `/healthz`, `/readyz` that pings the database, `/metrics`) |
| [config/crd/](config/crd) | the generated CRD (the chart carries a copy in `templates/operator-crd.yaml`) |

## What one reconcile does, in order

1. **Finalizer** added first, so Kubernetes cannot forget a Tenant before its cleanup ran.
2. **Ownership:** if another Tenant (older) claims the same `tenantId`, report `TenantIDConflict` and do nothing else.
3. **Secret** created if absent (labelled with the Tenant's UID; a Secret without the label is never adopted).
4. **Register** the key's hash in `api_keys` (idempotent). The Secret comes first because the database never has the plaintext.
5. **Revoke superseded keys** (same name, `k8s/<namespace>/<name>`), only now that the new one is registered.
6. **Limits** converged by diff (rules already equal are not rewritten); extra rules for the tenant are deleted.
7. **Status** written only if it changed.

A settled Tenant is re-checked every `--resync` (10 m) to undo drift.

## Run, test, regenerate

```bash
make operator-test          # unit tests + the provisioner against real Postgres (Docker or TEST_DATABASE_URL)
make operator-manifests     # controller-gen: deepcopy, CRD, and the chart's copy of the CRD (CI fails if stale)
make docker-build IMAGE_TAG=dev REGISTRY=jobscheduler && make kind-up && make operator-verify
```

`DATABASE_URL` is required; the chart passes the same secret the other components use. Flags: `--leader-elect`, `--watch-namespace` (namespaced mode: a Role instead of a ClusterRole), `--resync`, `--db-max-conns`, `--metrics-bind-address`, `--health-probe-bind-address`.

## Limits

Webhook endpoints are not managed (a signing secret is shown once and an endpoint has no stable name); no admission webhook (conflicts are reported after creation); only `v1alpha1`; in namespaced mode a tenant id is only checked for conflicts inside the watched namespace.
