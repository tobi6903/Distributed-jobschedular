#!/usr/bin/env bash
# Verifies the Tenant operator on a real cluster, against the real scheduler API and database.
#
#   make docker-build IMAGE_TAG=dev REGISTRY=jobscheduler && make kind-up && make operator-verify
#
# It installs the operator into the running release (helm upgrade with operator.enabled), then drives it through
# what the controller promises: validation in the CRD, provisioning a key and limits, drift repair, rotation,
# conflicts, deletion policies, a leader failover, a delete while the operator is down, and a database outage in the
# middle of provisioning. Every check talks to the real API with the key the operator produced.
#
# Run it AFTER scripts/k8s-verify.sh: that script turns NetworkPolicies on with its own values, and with the operator
# enabled those would also need networkPolicy.kubeApi.cidr.
source "$(dirname "$0")/lib-k8s.sh"
D="${REL}-jobscheduler"; OP="$D-operator"
PORT="${API_PORT:-18080}"; PF_PID=""
LEASE="jobscheduler-operator.jobscheduler.dev"

cleanup() {
  [ -n "$PF_PID" ] && kill "$PF_PID" 2>/dev/null || true
  # Best effort: leave the cluster without our test tenants.
  K delete tenant --all --wait=false >/dev/null 2>&1 || true
}
trap cleanup EXIT

# ---- helpers ----
tenant_yaml() { # name [extra spec lines, indented by 2]
  printf 'apiVersion: jobscheduler.dev/v1alpha1\nkind: Tenant\nmetadata:\n  name: %s\nspec:\n%s\n' "$1" "${2:-  {\}}"
}
apply() { tenant_yaml "$@" | K apply -f - >/dev/null; }
cond()   { K get tenant "$1" -o jsonpath="{.status.conditions[?(@.type=='$2')].status}" 2>/dev/null; }
reason() { K get tenant "$1" -o jsonpath="{.status.conditions[?(@.type=='Ready')].reason}" 2>/dev/null; }
ready()  { cond "$1" Ready; }
reason_is() { [ "$(reason "$1")" = "$2" ]; }
secret_key() { K get secret "$1" -o jsonpath='{.data.apiKey}' 2>/dev/null | base64 -d; }
# http_code <key>: the status code of a job submission made with that key, through the real API.
http_code() { curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $1" -H 'Content-Type: application/json' \
  -d '{"type":"noop"}' "localhost:$PORT/jobs"; }
key_ok()  { [ "$(http_code "$1")" = 201 ]; }
key_dead() { [ "$(http_code "$1")" = 401 ]; }
limits_of() { PSQL -c "select coalesce(string_agg(queue||':'||coalesce(max_running::text,'-')||':'||coalesce(rate_per_second::text,'-')||':'||coalesce(burst::text,'-')||':'||coalesce(max_backlog::text,'-'), ',' order by queue), '') from queue_limits where tenant_id='$1'"; }
active_keys() { PSQL -c "select count(*) from api_keys where tenant_id='$1' and revoked_at is null"; }
exists() { K get "$@" >/dev/null 2>&1; }
gone()   { ! exists "$@"; }
rejects() { # <expected message> <name> <spec>: the API server must refuse this Tenant, saying why
  local out; out=$(tenant_yaml "$2" "$3" | K apply -f - 2>&1) && { echo "accepted: $2" >&2; return 1; }
  case "$out" in *"$1"*) return 0;; esac; echo "wrong rejection for $2: $out" >&2; return 1
}
tstatus() { K get tenant "$1" -o jsonpath='{.status.tenantId}/{.status.appliedLimits}' 2>/dev/null; }
patch_rejects() { # <name> <expected message> <merge patch>
  local out; out=$(K patch tenant "$1" --type merge -p "$3" 2>&1) && { echo "patch was accepted" >&2; return 1; }
  case "$out" in *"$2"*) return 0;; esac; echo "wrong rejection: $out" >&2; return 1
}
# has_event <tenant> <reason>: an event with that reason was recorded about the Tenant.
has_event() { [[ "$(K get events --field-selector "involvedObject.name=$1" -o jsonpath='{.items[*].reason}' 2>/dev/null)" == *"$2"* ]]; }
# metrics_seen <source-namespace> <pod>: REACHABLE if a throwaway pod in that namespace can read the pod's /metrics and it
# has the tenant controller's reconcile-error series, else BLOCKED. Reading from the namespace Prometheus runs in (not
# through the API server's pod proxy, which the NetworkPolicy rightly refuses) tests both the series and the policy.
metrics_seen() {
  local ip; ip=$(K get pod "$2" -o jsonpath='{.status.podIP}' 2>/dev/null)
  kubectl --context "$CTX" -n "$1" run "probe-$RANDOM" --rm -i --restart=Never --image=busybox:1.36 -q --command -- \
    sh -c "wget -qO- -T 4 http://$ip:8080/metrics 2>/dev/null | grep -F reconcile_errors_total | grep -qF tenant && echo REACHABLE || echo BLOCKED" 2>/dev/null | tail -1
}
operator_ready() { K get deploy "$OP" -o jsonpath='{.status.readyReplicas}' 2>/dev/null; }
leader_pod() { K get lease "$LEASE" -o jsonpath='{.spec.holderIdentity}' 2>/dev/null | sed 's/_.*//'; }

# ---------------------------------------------------------------------------------------------------------------
echo "== 0. Install the operator into the running release"
# HELM_EXTRA: more helm arguments, for a cluster without KEDA, e.g. HELM_EXTRA="--set keda.enabled=false --set api.autoscaling.enabled=false"
# shellcheck disable=SC2086  # word splitting of HELM_EXTRA is the point
helm upgrade --install "$REL" "$ROOT/deploy/helm/jobscheduler" --kube-context "$CTX" -n "$NS" \
  -f "$ROOT/deploy/kind/values-kind.yaml" --set operator.enabled=true --set operator.resync=15s ${HELM_EXTRA:-} \
  --wait --timeout 300s >/dev/null
PSQL -c "delete from queue_limits; delete from api_keys where name like 'k8s/%'" >/dev/null
check "Tenant CRD is established" kubectl --context "$CTX" get crd tenants.jobscheduler.dev -o name
check "both operator replicas are ready (readiness means the database answers)" wait_eq 60 2 operator_ready
# has_leader re-reads the Lease on EVERY poll. (`wait_for 30 test -n "$(leader_pod)"` evaluated the Lease once, before
# waiting: on a slow runner it did not exist yet, so the check failed after 60 s even though a leader appeared seconds later.)
has_leader() { [ -n "$(leader_pod)" ]; }
check "one replica holds the leader Lease" wait_for 30 has_leader
K port-forward "svc/$D-api" "$PORT:80" >/dev/null 2>&1 & PF_PID=$!
check "API reachable through the Service" wait_for 30 curl -fsS "localhost:$PORT/healthz"

# ---------------------------------------------------------------------------------------------------------------
echo "== 1. The CRD itself rejects bad specs (admission, before any controller runs)"
check "burst without a rate" rejects "burst needs ratePerSecond" bad1 '  limits:
    - {queue: q, maxRunning: 1, burst: 5}'
check "a rule that limits nothing" rejects "set at least one of maxRunning" bad2 '  limits:
    - {queue: q}'
check "max_running of zero" rejects "should be greater than or equal to 1" bad3 '  limits:
    - {queue: q, maxRunning: 0}'
check "an invalid tenant id" rejects "should match" bad4 '  tenantId: Not_Valid'
check "an unknown deletion policy" rejects "Unsupported value" bad5 '  deletionPolicy: Maybe'
check "a negative rotation grace period" rejects "rotationGracePeriod must be between 0s and 168h" bad6 '  rotationGracePeriod: -1h'
check "a rotation grace period over 7 days" rejects "rotationGracePeriod must be between 0s and 168h" bad7 '  rotationGracePeriod: 200h'
apply imm '  tenantId: imm'
check "a tenantId cannot be changed once set" patch_rejects imm "tenantId is immutable" '{"spec":{"tenantId":"other"}}'
check "none of the rejected specs reached the cluster" test "$(K get tenant --no-headers 2>/dev/null | grep -c '^bad')" = 0
K delete tenant imm --wait=true >/dev/null

# ---------------------------------------------------------------------------------------------------------------
echo "== 2. A Tenant becomes a working API key and queue limits"
apply acme '  limits:
    - {queue: default, maxRunning: 4, ratePerSecond: 500m}
    - {queue: email, maxBacklog: 100}'
check "Tenant becomes Ready" wait_eq 60 True ready acme
check "its Secret exists, labelled with the Tenant's UID" test "$(K get secret acme-api-key -o jsonpath='{.metadata.labels.jobscheduler\.dev/tenant-uid}')" = "$(K get tenant acme -o jsonpath='{.metadata.uid}')"
KEY1=$(secret_key acme-api-key)
check "the key has the scheduler's format" test "${KEY1:0:3}" = js_
check "exactly one active key is registered for the tenant, named after the Tenant" test "$(PSQL -c "select count(*) from api_keys where tenant_id='acme' and revoked_at is null and name='k8s/$NS/acme'")" = 1
check "the limits are in the database (500m became 0.5/s, burst defaulted to 1)" test "$(limits_of acme)" = "default:4:0.5:1:-,email:-:-:-:100"
check "status reports the effective tenant id and 2 limits" test "$(tstatus acme)" = acme/2
check "the controller recorded events about the Tenant (so its events RBAC works)" wait_for 20 has_event acme KeyCreated
check "THE KEY WORKS: a job submitted with it is accepted" key_ok "$KEY1"
JOB=$(curl -s -H "Authorization: Bearer $KEY1" -H 'Content-Type: application/json' -d '{"type":"noop"}' "localhost:$PORT/jobs" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')
check "and the job belongs to the tenant the operator provisioned" test "$(PSQL -c "select tenant_id from jobs where id='$JOB'")" = acme
check "a made-up key is refused" key_dead "js_not-a-real-key"

# ---------------------------------------------------------------------------------------------------------------
echo "== 3. Drift made behind the operator's back is undone (resync 15s)"
PSQL -c "update queue_limits set max_running=99 where tenant_id='acme' and queue='default'" >/dev/null
PSQL -c "insert into queue_limits (queue, tenant_id, max_running, tokens) values ('rogue','acme',1,0)" >/dev/null
check "an edited limit is restored" wait_eq 40 "default:4:0.5:1:-,email:-:-:-:100" limits_of acme
check "a limit added by hand is removed (the operator owns ALL of the tenant's rules)" test "$(PSQL -c "select count(*) from queue_limits where tenant_id='acme' and queue='rogue'")" = 0

echo "== 4. Editing the spec takes effect at once"
K patch tenant acme --type merge -p '{"spec":{"limits":[{"queue":"default","maxRunning":8,"ratePerSecond":"500m"}]}}' >/dev/null
check "the new value is applied and the dropped rule deleted" wait_eq 30 "default:8:0.5:1:-" limits_of acme
check "status follows (1 limit)" wait_eq 20 acme/1 tstatus acme

# ---------------------------------------------------------------------------------------------------------------
echo "== 5. Deleting the Secret rotates the key"
K delete secret acme-api-key >/dev/null
check "a new Secret appears" wait_for 40 exists secret acme-api-key
KEY2=$(secret_key acme-api-key)
check "with a different key" test -n "$KEY2" -a "$KEY2" != "$KEY1"
check "the new key works" wait_for 20 key_ok "$KEY2"
check "the old key stopped working" key_dead "$KEY1"
check "still exactly one active key" wait_eq 20 1 active_keys acme
check "the Tenant is Ready again" wait_eq 30 True ready acme

# ---------------------------------------------------------------------------------------------------------------
echo "== 5b. Rotation with a grace period: the old key keeps working, then stops on time"
GRACE=40
retiring() { local v; v=$(K get tenant "$1" -o jsonpath='{.status.retiringKeys}' 2>/dev/null); echo "${v:-0}"; }
apply graceful "  rotationGracePeriod: ${GRACE}s"
check "the Tenant becomes Ready" wait_eq 60 True ready graceful
GK1=$(secret_key graceful-api-key)
check "its key works" key_ok "$GK1"
# The operator does not watch Secrets (that would need list/watch on all of them), so it notices this delete at its next
# resync; the grace period is counted from when the NEW key is registered, not from this delete.
K delete secret graceful-api-key >/dev/null
check "a new Secret appears" wait_for 40 exists secret graceful-api-key
GK2=$(secret_key graceful-api-key)
check "with a different key" test -n "$GK2" -a "$GK2" != "$GK1"
check "the new key works" wait_for 20 key_ok "$GK2"
check "THE OLD KEY STILL WORKS inside the grace period" key_ok "$GK1"
check "two keys are active" wait_eq 20 2 active_keys graceful
check "status.retiringKeys says one key is on its way out" wait_eq 20 1 retiring graceful
check "an event announced the grace period" wait_for 20 has_event graceful KeyRotated
check "THE OLD KEY IS REVOKED when its window ends" wait_for $((GRACE + 40)) key_dead "$GK1"
# Timing from the database's own timestamps (successor registered -> old key revoked), so neither this script's polling
# nor the operator's delay in noticing the delete is in the number.
grace_gap() { PSQL -c "select floor(extract(epoch from (a.revoked_at - b.created_at))) from
  (select * from api_keys where tenant_id='graceful' order by created_at limit 1) a,
  (select * from api_keys where tenant_id='graceful' order by created_at offset 1 limit 1) b"; }
GAP=$(grace_gap)
check "it was not revoked early (${GAP}s after its replacement was registered, grace ${GRACE}s)" test "${GAP:-0}" -ge "$GRACE"
check "it was revoked promptly, not a resync later (${GAP}s; the resync is 15s)" test "${GAP:-999}" -le $((GRACE + 5))
check "the new key still works" key_ok "$GK2"
check "one key is active again" wait_eq 20 1 active_keys graceful
check "status.retiringKeys is back to 0" wait_eq 20 0 retiring graceful
# Deleting a Tenant that still has a key inside its window revokes that key too.
K delete secret graceful-api-key >/dev/null
# Touching the Tenant (any update) reconciles it at once, instead of waiting for the next resync.
K annotate tenant graceful jobscheduler.dev/touched="$(date +%s)" --overwrite >/dev/null
secret_key_changed() { local k; k=$(secret_key "$1"); [ -n "$k" ] && [ "$k" != "$2" ]; }   # re-reads the Secret on every try
check "a second rotation, triggered by touching the Tenant, produces a third key within 10s (well under the 15s resync)" wait_for 5 secret_key_changed graceful-api-key "$GK2"
GK3=$(secret_key graceful-api-key)
check "the previous key works again alongside it (inside its own window)" wait_for 20 key_ok "$GK2"
K delete tenant graceful --wait=true >/dev/null
check "deleting the Tenant revokes the key that was still inside its window" key_dead "$GK2"
check "and the current one" key_dead "$GK3"
check "no key of the tenant remains active" test "$(active_keys graceful)" = 0

# ---------------------------------------------------------------------------------------------------------------
echo "== 6. Two Tenants cannot share a tenant id"
apply acme-copy '  tenantId: acme
  limits:
    - {queue: default, maxRunning: 1}'
check "the newer one is refused" wait_eq 40 TenantIDConflict reason acme-copy
check "it created no Secret" gone secret acme-copy-api-key
check "the owner is untouched: still Ready" test "$(ready acme)" = True
check "the owner's key still works" key_ok "$KEY2"
check "the loser's limits were never applied" test "$(limits_of acme)" = "default:8:0.5:1:-"
K delete tenant acme-copy --wait=true >/dev/null
check "deleting the loser does not revoke the owner's key" key_ok "$KEY2"
check "nor change its limits" test "$(limits_of acme)" = "default:8:0.5:1:-"

# ---------------------------------------------------------------------------------------------------------------
echo "== 7. A foreign Secret is never adopted, a hand-revoked key is never revived"
K create secret generic squat-api-key --from-literal=apiKey=js_squatted-by-somebody-else-xxxxxxxxxx >/dev/null
apply squat
check "a pre-existing Secret that the Tenant did not create is refused" wait_eq 40 SecretNotOwned reason squat
check "its content was not touched" test "$(secret_key squat-api-key)" = js_squatted-by-somebody-else-xxxxxxxxxx
check "and nothing was registered for it" test "$(PSQL -c "select count(*) from api_keys where tenant_id='squat'")" = 0
K delete tenant squat --wait=true >/dev/null; K delete secret squat-api-key >/dev/null
apply revoked
wait_eq 40 True ready revoked >/dev/null || true
PSQL -c "update api_keys set revoked_at=now() where tenant_id='revoked'" >/dev/null
check "a key revoked by hand is reported (within the resync)" wait_eq 40 KeyRevoked reason revoked
check "and stays revoked: the operator does not revive it" key_dead "$(secret_key revoked-api-key)"
K delete tenant revoked --wait=true >/dev/null

# ---------------------------------------------------------------------------------------------------------------
echo "== 8. deletionPolicy: Retain leaves the scheduler's data and the Secret alone"
apply keeper '  deletionPolicy: Retain
  limits:
    - {queue: default, maxRunning: 3}'
check "keeper is Ready" wait_eq 60 True ready keeper
KEEP=$(secret_key keeper-api-key)
K delete tenant keeper --wait=true >/dev/null
check "the Tenant is gone" gone tenant keeper
check "its key still works" key_ok "$KEEP"
check "its Secret survived" exists secret keeper-api-key
check "its limit survived" test "$(limits_of keeper)" = "default:3:-:-:-"

# ---------------------------------------------------------------------------------------------------------------
echo "== 9. The standby takes over when the leader's process dies"
# SIGKILL the leader's container (crictl, like an OOM kill). Deleting the pod is NOT the same test: a force-deleted
# pod's container keeps running for a moment, long enough to reconcile the next Tenant, so nothing would fail over.
LEADER_ID=$(K get lease "$LEASE" -o jsonpath='{.spec.holderIdentity}')
L=${LEADER_ID%%_*}
read -r node cid <<<"$(K get pod "$L" -o jsonpath='{.spec.nodeName} {.status.containerStatuses[0].containerID}')"
docker exec "$node" crictl stop -t 0 "${cid#containerd://}" >/dev/null
t0=$(date +%s)
apply failover '  limits:
    - {queue: default, maxRunning: 2}'
check "a Tenant created while there was no leader is provisioned" wait_eq 90 True ready failover
echo "        (leader $L killed; the new Tenant was Ready after $(( $(date +%s) - t0 ))s)"
check "its key works" key_ok "$(secret_key failover-api-key)"
check "a different process holds the Lease now (identity changed)" test "$(K get lease "$LEASE" -o jsonpath='{.spec.holderIdentity}')" != "$LEADER_ID"
check "the operator is back to 2 ready replicas" wait_eq 60 2 operator_ready

# ---------------------------------------------------------------------------------------------------------------
echo "== 10. A delete that happens while the operator is down is not forgotten (finalizer)"
K scale "deploy/$OP" --replicas=0 >/dev/null
wait_eq 30 "" operator_ready >/dev/null || true
K delete tenant acme --wait=false >/dev/null
sleep 5
check "the Tenant is held by its finalizer, not forgotten" test -n "$(K get tenant acme -o jsonpath='{.metadata.deletionTimestamp}' 2>/dev/null)"
check "nothing was cleaned up while nobody was watching (honest state)" key_ok "$KEY2"
K scale "deploy/$OP" --replicas=2 >/dev/null
check "the operator comes back and finishes the delete" wait_for 90 gone tenant acme
check "the tenant's key is revoked" key_dead "$KEY2"
check "its limits are gone" test "$(limits_of acme)" = ""
check "its Secret is gone" gone secret acme-api-key
check "no active key remains" test "$(active_keys acme)" = 0
check "the other tenants were not touched" key_ok "$KEEP"

# ---------------------------------------------------------------------------------------------------------------
echo "== 11. A database outage in the middle of provisioning loses no key"
check "operator is ready again before the outage" wait_eq 60 2 operator_ready
ADMIN() { K exec "${REL}-jobscheduler-postgres-0" -- psql -U jobs -d postgres -Atq "$@"; }
ADMIN -c "alter database jobs allow_connections false" >/dev/null
ADMIN -c "select pg_terminate_backend(pid) from pg_stat_activity where datname='jobs'" >/dev/null
apply outage '  limits:
    - {queue: default, maxRunning: 5}'
check "the Tenant reports the failure instead of pretending" wait_eq 60 ProvisioningFailed reason outage
check "the Secret already exists: it is written BEFORE the database registration" exists secret outage-api-key
KEY_OUT=$(secret_key outage-api-key)
ADMIN -c "alter database jobs allow_connections true" >/dev/null
check "once the database is back the Tenant becomes Ready (retry with backoff)" wait_eq 120 True ready outage
check "with the SAME key that was in the Secret during the outage" test "$(secret_key outage-api-key)" = "$KEY_OUT"
check "and that key works" wait_for 40 key_ok "$KEY_OUT"
check "exactly one key was registered (no second one minted)" test "$(active_keys outage)" = 1

# ---------------------------------------------------------------------------------------------------------------
echo "== 11b. The metric the TenantReconcileErrors alert is built on exists"
check "the operator's metrics Service exists (what a ServiceMonitor selects)" exists svc "$OP"
kubectl --context "$CTX" create namespace monitoring >/dev/null 2>&1 || true
check "the leader exports controller_runtime_reconcile_errors_total for the tenant controller (read from the monitoring namespace)" \
  wait_eq 10 REACHABLE metrics_seen monitoring "$(leader_pod)"
if exists networkpolicy "$OP-metrics-ingress"; then
  check "NetworkPolicy is on: the same read from the default namespace is BLOCKED" \
    wait_eq 5 BLOCKED metrics_seen default "$(leader_pod)"
else
  echo "  SKIP  NetworkPolicy is off in this release, so the metrics ingress rule was not tested"
fi

echo "== 12. Cleanup"
K delete tenant --all --wait=true >/dev/null 2>&1 || true
K delete secret keeper-api-key --ignore-not-found >/dev/null
PSQL -c "update api_keys set revoked_at=now() where tenant_id='keeper' and revoked_at is null; delete from queue_limits where tenant_id='keeper'" >/dev/null
check "no Tenant is left" test "$(K get tenant --no-headers 2>/dev/null | wc -l)" = 0
check "no operator-registered key is still active" test "$(PSQL -c "select count(*) from api_keys where name like 'k8s/%' and revoked_at is null")" = 0
check "no operator pod is crash-looping" test "$(K get pods -l app.kubernetes.io/component=operator --no-headers | awk '$3!="Running"' | wc -l)" = 0

[ "$FAILED" = 0 ] && echo "OPERATOR VERIFY PASSED" || { echo "OPERATOR VERIFY FAILED"; exit 1; }
