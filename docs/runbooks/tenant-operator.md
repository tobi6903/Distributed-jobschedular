# Tenant operator: Tenants not provisioning

**Alert:** `TenantReconcileErrors`. Also the place to look when `kubectl get tenant` shows `Ready` other than `True`.

## What it means

The operator (see [DESIGN section 24](../DESIGN.md)) turns a `Tenant` resource into an API key (a Secret) and queue limits (rows in `queue_limits`). `TenantReconcileErrors` means reconciles have been *failing* for 15 minutes: nothing is being provisioned or cleaned up. A blip retries with backoff and does not page. Problems the user has to fix (a tenant id conflict, a foreign Secret) are **not** errors; they show up as conditions, not in this alert.

## First checks

```bash
kubectl get tenant -A                                  # Ready column; Limits and Secret too
kubectl -n <ns> get tenant <name> -o jsonpath='{range .status.conditions[*]}{.type}={.status} {.reason}: {.message}{"\n"}{end}'
kubectl -n <release-ns> get pods -l app.kubernetes.io/component=operator   # both replicas Ready?
kubectl -n <release-ns> logs deploy/<release>-jobscheduler-operator --tail=100
kubectl -n <release-ns> get lease jobscheduler-operator.jobscheduler.dev -o jsonpath='{.spec.holderIdentity}'
```

A pod that is not Ready usually means the operator cannot reach the database (`/readyz` pings it). That is the same problem as [database-down.md](database-down.md).

## Diagnose: the `Ready` reason

| Reason | Meaning | What to do |
|---|---|---|
| `ProvisioningFailed` | The database refused or was unreachable. Retried with exponential backoff (up to about 17 minutes between tries). The key Secret already exists and is reused, so nothing is lost. | Fix the database or the network path (`networkPolicy` egress for the operator), see [database-down.md](database-down.md). To retry at once: `kubectl -n <ns> annotate tenant <name> retry=$(date +%s) --overwrite`. |
| `TenantIDConflict` | Another Tenant (older, or equal age and sorted first) owns this `tenantId`. This one provisions nothing. | Pick a different `spec.tenantId` on the new one, or delete the loser. The message names the owner. |
| `SecretNotOwned` | The key Secret already exists and this Tenant did not create it (no `jobscheduler.dev/tenant-uid` label). The operator will not read or overwrite it: it could hold another tenant's key. | Set `spec.keySecretName` to a free name, or delete the stranger Secret if it is yours. |
| `InvalidSecret` | The Secret has no usable `apiKey` entry. | Delete the Secret: the operator mints a new key and revokes the old one. |
| `KeyRevoked` | The scheduler has this key marked revoked (someone revoked it by hand). The operator never un-revokes. | Delete the Secret to rotate to a new key. |
| `KeyBelongsToAnotherTenant` | The key in the Secret is registered to a different tenant (the Secret was edited). | Delete the Secret (it was made by the operator, so it is replaced). Find out who edited it. |
| `InvalidSpec` | `tenantId` changed after creation, or a limit was rejected. The message says which. | Revert the change. A tenant id cannot be renamed: create a new Tenant and move traffic. |

## Mitigate

- **Rotate a key** (leak, departure): `kubectl -n <ns> delete secret <name>-api-key`, then **touch the Tenant so the operator notices at once**: `kubectl -n <ns> annotate tenant <name> jobscheduler.dev/touched=$(date +%s) --overwrite`. The operator does not watch Secrets (that would need list and watch on every Secret in the namespace, which the Role deliberately does not grant), so without the touch it notices the deletion at its next resync, up to `operator.resync` later (**10 minutes by default**: for a leaked key that is 10 minutes of a valid key). Measured: a new Secret 1.2 s after the touch, against a 15 s resync. The operator creates a new Secret, registers the new key, and only then revokes the old one. Consumers must re-read the Secret. **With `spec.rotationGracePeriod` (for example `10m`) the old key keeps working for that long after the new one is registered**; `kubectl get tenant <name> -o jsonpath='{.status.retiringKeys}'` says how many are still on their way out, and the operator revokes each one on time (about a second after its deadline). To end a window early, revoke the key by hand (`jobctl` or an `UPDATE api_keys SET revoked_at = now()`); deleting the Tenant revokes every key at once. The old key is gone from the cluster once the Secret is deleted: the window only helps consumers that already hold it.
- **A Tenant stuck in deletion** (`deletionTimestamp` set, still listed): the finalizer is waiting for the operator, which is down or cannot reach the database. Restore the operator; the cleanup then finishes by itself. Removing the finalizer by hand skips the cleanup: the tenant's keys stay active and its limits stay in place. If you must, revoke them yourself: `update api_keys set revoked_at = now() where tenant_id = '<id>' and revoked_at is null;` and `delete from queue_limits where tenant_id = '<id>';`.
- **Uninstalling the chart keeps the CRD and every Tenant** (`helm.sh/resource-policy: keep`): deleting a CRD deletes all its Tenants, and their finalizers would revoke real keys. Delete Tenants first if that is what you want.
- **Limits drift:** the operator owns *all* of a Tenant's limit rules and corrects edits made with `jobctl` or SQL at the next resync (10 minutes by default, `operator.resync`). Change the Tenant instead.

## Follow up

- The operator reads Secrets with `get`, `create` and `delete` only (no `list`, no `watch`), in one namespace unless `operator.scope=cluster`. If a Tenant outside `operator.watchNamespace` is ignored, that is why.
- `deletionPolicy: Retain` leaves keys, limits and the Secret in place when a Tenant is deleted (use it for tenants managed by a GitOps tool that might prune by accident).
