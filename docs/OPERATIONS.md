# Operations Guide

How to run, size, scale, and debug the scheduler, and an honest account of **what breaks first**.

## Components and configuration

| Binary | Role | Scale |
|---|---|---|
| `api` | HTTP API: submit, status, replay, schedules | Horizontally, stateless (HPA on CPU) |
| `worker` | Claims and executes jobs; also runs the lease reaper and the retention sweeper | Horizontally (KEDA on backlog) |
| `scheduler` | Fires cron schedules; every replica also runs the webhook relay | 2+ replicas for HA; **one leads** the cron, the rest are standbys; all of them deliver webhooks |
| `jobctl` | Migrations, API keys, CLI | One-shot (migration Job) |
| `operator` | Kubernetes only, optional (`operator.enabled`): turns `Tenant` resources into API keys and limits | 2 replicas, one active (Lease) |

All configuration is environment variables, validated at startup (all errors reported at once).

| Variable | Default | Meaning |
|---|---|---|
| `DATABASE_URL` | required | Postgres connection string |
| `DB_MAX_CONNS` | 10 | Pool size **per process**. Compose/Helm set API 40, worker 20, scheduler 5 (see sizing below) |
| `LOG_LEVEL` | info | debug, info, warn, error |
| `HTTP_ADDR` (api) | `:8080` | |
| `SHUTDOWN_DELAY` / `SHUTDOWN_TIMEOUT` (api) | 5s / 20s | Stay unready, then drain connections |
| `METRICS_ADDR` | `:9100` worker, `:9101` scheduler | `/metrics` and `/healthz` |
| `WORKER_QUEUES` | `default` | Comma list, polled in order (strict queue priority) |
| `WORKER_CONCURRENCY` | 10 | Jobs executing at once per worker |
| `WORKER_BATCH_SIZE` | = concurrency | Jobs claimed per round trip |
| `WORKER_POLL_INTERVAL` | 1s | Idle sleep (jittered +/-20%). This bounds pickup latency when idle. |
| `WORKER_LEASE` | 30s | Visibility timeout. Heartbeat is lease/3. |
| `WORKER_DEFAULT_TIMEOUT` | 5m | Per-job timeout when the job sets none |
| `WORKER_SHUTDOWN_GRACE` | 30s | Drain time on SIGTERM before cancelling stragglers |
| `WORKER_REAP_INTERVAL` | 10s | How often expired leases are recovered |
| `WORKER_COMPLETE_BATCH` | false | Group "succeeded" writes into one commit (group commit). See [Completion batching](#completion-batching) |
| `WORKER_COMPLETE_BATCH_LINGER` / `_MAX` | 0 / = concurrency | Optional extra wait to fill a batch (leave at 0) / most results per statement |
| `WORKER_NOTIFY` | false | `LISTEN` for wake-up notifications: an idle worker claims in milliseconds instead of at its next poll. Costs one extra dedicated connection per worker. See [Wake-up notifications](#wake-up-notifications) |
| `WORKER_NOTIFY_FALLBACK_POLL` | 0 (= `WORKER_POLL_INTERVAL`) | Idle poll interval while the worker is listening. Raising it cuts idle queries but delays retried and scheduled jobs |
| `NOTIFY` / `NOTIFY_WINDOW` | false / 25ms | API and scheduler: publish a notification when a job becomes runnable, at most one per queue per window |
| `RETENTION` | 168h | Finished jobs are deleted after this (also the idempotency-key dedup window); the scheduler's relay uses it for delivered and dead webhook events |
| `OUTBOX_RELAY` (scheduler) | true | Run the webhook relay in this replica. Also `OUTBOX_CONCURRENCY` (32), `OUTBOX_TIMEOUT` (10s), `OUTBOX_MAX_ATTEMPTS` (10), `OUTBOX_BACKOFF_BASE` / `_CAP` (10s / 1h), `OUTBOX_POLL` (1s), `OUTBOX_BATCH` (50). See [Webhooks](#webhooks-job-events-through-the-outbox) |
| `WEBHOOK_ALLOW_PRIVATE` (api, scheduler) | false | **Development only**: accept `http://` and private or loopback webhook addresses (turns the SSRF guard off) |
| `BACKOFF_BASE` / `BACKOFF_CAP` | 5s / 1h | Retry delay: `min(cap, base*2^(n-1))` with equal jitter |
| `SCHEDULER_TICK` | 1s | How often the leader looks for due schedules |
| `SCHEDULER_ELECTION_RETRY` | 5s | Standby retry interval (about the worst-case cron failover time) |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | unset | Enables trace export when set |

### The shutdown contract (get this right)

`terminationGracePeriodSeconds` must be **greater than** `WORKER_SHUTDOWN_GRACE`, which should be **at least the longest job timeout you allow**. The Helm chart derives all three from `worker.maxJobTimeoutSeconds` (grace period = max timeout + 15s). If you set the Kubernetes value lower, the kubelet SIGKILLs a draining worker: its jobs are not lost (leases expire and the reaper re-queues them) but they run again and consume an attempt.

## Sizing

### Database connections: the first thing to budget

```
total connections = (api pods + worker pods + scheduler pods) x their DB_MAX_CONNS  +  1 per scheduler (election session)  +  1 per worker if WORKER_NOTIFY (its LISTEN session; a second short-lived connection is opened for its self-test each time it (re)connects)
```

This must stay under Postgres `max_connections` (minus headroom for migrations, `psql`, monitoring). The shipped defaults are **per component** (Compose and the Helm chart): API 40, worker 20, scheduler 5 (the process default, for anything else, is 10). With 2 API pods, 2 workers and 2 schedulers that is 80 + 40 + 12 = 132 connections, within the Compose Postgres's `max_connections=200`. With 40 workers and 10 API pods it is 1,200: above any default Postgres. Options, in order of preference: lower the pool sizes (but see the next paragraph before cutting them), raise `max_connections` with enough RAM, or put **PgBouncer in transaction mode** in front of the API and workers. **Never put the scheduler behind a transaction-mode pooler**: its advisory-lock leader election needs a real session.

**The pool is also a throughput cap, so do not size it only to save connections.** A request holds a connection for the whole of its durable commit, so a pod can do at most about `pool size / commit latency` requests per second. **It only bites when the database is busy.** Measured on the Compose stack by `scripts/perf-collect.sh` (400 req/s for 20 s, k6; see the chart in the README):

| API `DB_MAX_CONNS` | idle database: p95 | database under commit pressure*: p95 | achieved req/s under pressure | iterations dropped |
|---|---|---|---|---|
| 10 | 17 ms | **1,637 ms** | 395 | 1,163 |
| 40 (shipped default) | 18 ms | **146 ms** | 463 (1.2% of requests failed) | 117 |

\* a 60,000-job backlog draining on 8 workers throughout, so every completion is a commit competing with the API's.

On a quiet database both pool sizes are identical, which is why this is easy to miss in a light test and expensive to discover in production. Size the pool for the *busy* case.

The same applies to workers, where every finished job needs a connection to record its result: a worker with a small pool serialises completions and cannot use its concurrency slots. Under pressure Postgres showed 16 backends waiting on `LWLock:WALWrite`, the group-commit ceiling described under "What breaks first". The real limit is the database; the pool must simply not be the *first* limit you hit.

### Worker concurrency and replicas

Handlers are usually I/O bound, so `WORKER_CONCURRENCY` can be much higher than CPU count. Size replicas so that `replicas x concurrency` covers your peak arrival rate times mean job duration (Little's law: in-flight = rate x duration). Example: 200 jobs/s of 2s jobs needs 400 slots, i.e. 20 workers at concurrency 20. KEDA's `jobsPerReplica` target (default 100) should be roughly `concurrency x (seconds of backlog you tolerate) / mean job seconds`.

### Completion batching

`WORKER_COMPLETE_BATCH=true` (Helm: `worker.completeBatch`) makes each worker write its "succeeded" results in groups instead of one commit per job. It is **off by default** because it only pays once commits are the bottleneck.

**How it works.** Each finishing job hands its result to a per-worker flusher and waits. The flusher writes everything that has accumulated in one statement (`UPDATE ... FROM unnest(ids, workers, attempts)`), then immediately writes whatever accumulated while that write was in flight. There is no timer, so an idle worker adds no latency, and under load the batch size follows the commit latency by itself. The fence is applied per row, so a job whose lease was lost is rejected on its own and never affects its neighbours. Failures, retries and releases are still written one at a time.

**Measured** (20,000 no-op jobs, 5 runs per cell, medians; see [the chart](../README.md#completion-batching-fewer-commits-more-throughput-once-commits-are-the-limit)):

| Workers | One commit per job | Group commit | Commits per job (off / on) |
|---|---|---|---|
| 1 | 1,156 jobs/s | 1,159 | 1.01 / 0.28 |
| 2 | 2,015 | 1,869 | 0.96 / 0.30 |
| 4 | 3,234 | 3,292 | 0.91 / 0.29 |
| 8 | 3,997 | **6,054 (+51%)** | 0.84 / 0.24 |

**When to turn it on:** many workers on one database (the gain appears around 8 worker containers of 20 slots on the test machine), with `rate(pg_stat_database_xact_commit[1m])` high and the database, not the handlers, the limit. **When not to:** a handful of workers or slow handlers; there it changes nothing you can measure, and at 1 to 2 workers the numbers were within noise of the baseline.

**What it costs.** A successful job is recorded up to one write later than before, so a crash in that window re-runs the job. That is inside the at-least-once contract (the lease is far longer than the window), and the container chaos test passes with it on: 8 SIGKILLs, 12,000 of 12,000 jobs succeeded, 0 cron duplicates. A job still holds its execution slot and lease until its result is committed, so graceful shutdown is unchanged (verified: `docker stop` mid-job exits 0 and every job finishes on attempt 1).

**What it does not do.** Commits per job fell by 3.5x at 8 workers but throughput rose by 1.5x, not 3.5x: the remaining cost is the row updates, WAL volume and a host shared by every container. So commit rate was *a* limit, not the only one. Do not set `WORKER_COMPLETE_BATCH_LINGER`: a fixed 5 ms wait cost throughput at 1 and 2 workers (958 vs 1,156 and 1,595 vs 2,015 jobs/s) for no gain over plain group commit. The batch size is observable as `jobscheduler_complete_batch_size`.

### Wake-up notifications

`WORKER_NOTIFY=true` on workers and `NOTIFY=true` on the API and scheduler (Helm: `notify.enabled`, which sets all three) make an idle worker claim a new job in milliseconds instead of waiting for its next poll. It is **off by default**: it costs one extra connection per worker and only matters when pickup latency matters.

**What it does.** The API and scheduler send a Postgres `NOTIFY` after a job that is runnable now has committed (at most one per queue per `NOTIFY_WINDOW`, 25 ms, because `NOTIFY` serializes commits). Each worker holds a dedicated `LISTEN` connection and, on a hint, claims immediately with the usual `SKIP LOCKED` query. A hint only ends an idle sleep early, so losing one never loses a job: the poll still runs. Design and failure model: [DESIGN.md section 21](DESIGN.md#21-wake-up-notifications-listennotify).

**What it buys (measured, one shared machine).** For a job submitted to an idle fleet, median pickup 377 ms to 9 ms with 2 workers; with 8 workers polling on independent timers the baseline is already 69 ms and the median goes to 7 ms (p95 273 ms to 9 ms). The gain is largest for small fleets and the tail.

**What it does not do.**
- **It does not cut idle load by itself.** Empty polls per second were unchanged (8.0 at 8 workers). Only raising `WORKER_NOTIFY_FALLBACK_POLL` cuts them (0.8 at a 10 s fallback), and that has a price:
- **Retried and scheduled jobs are not announced.** They become runnable at a future time and are found by the poll. With a 10 s fallback a retried job started up to 8.9 s late in the measurement (3 of 12 were over 7 s late). Leave `WORKER_NOTIFY_FALLBACK_POLL` unset unless idle query volume is a real problem and your retry backoff is long compared with the fallback.
- **Many workers wake for one job.** About 7 of 8 woken workers find nothing (`jobscheduler_worker_wakeups_total{outcome="empty"}` against `claimed`). Each costs one indexed query; it is not a correctness issue.
- **Submit throughput:** no difference was detectable (median 1,548 vs 1,500 req/s over 8 pairs, p99 113 vs 114 ms), but the run-to-run noise was about +/-30%, so a small cost is not excluded.

**Rollout order.** Workers first (a listener with no publisher is harmless and just keeps polling), then the API and scheduler. Roll back in the opposite order, or just turn all three off: nothing else changes.

**Constraints.**
- The `LISTEN` connection must reach Postgres **directly or through a session-mode pooler**. A transaction-mode PgBouncer accepts `LISTEN` but never delivers notifications (measured). The listener detects this itself: after `LISTEN` a second connection sends a probe, and the listener reports healthy (`jobscheduler_worker_notify_listener_up` = 1) only if it arrives within 3 s. Behind such a pooler it stays at 0, logs `LISTEN succeeded but a probe ... was not delivered ... transaction-mode pooler`, retries with backoff, and the worker keeps polling at `WORKER_POLL_INTERVAL`. Nothing is lost and the fallback poll is not stretched; you just get no wake-ups. Point `DATABASE_URL` at Postgres directly (or a session-mode pooler) if you want them.
- Budget one more connection per worker (see "Database connections" above).
- Reconnection after a lost connection is automatic (backoff 1 s doubling to 30 s); a signal is sent after each reconnect. Verified through a real primary failover (`make failover-verify`): after the standby was promoted both listeners were healthy again about 3.5 s after the endpoint moved. After a much longer outage a listener can stay unhealthy for up to the backoff cap (30 s) after the database returns; workers poll normally at `WORKER_POLL_INTERVAL` meanwhile, so only the wake-up speed-up is delayed, never the work.

**Watching it.** `jobscheduler_worker_notify_listener_up` is 1 only while a worker is listening **and its probe was delivered** (a worker at 0 is polling only, which is also what a pooler in the way looks like; check its log for the reason); `jobscheduler_notifications_sent_total{result="error"}` counts hints that could not be sent; `jobscheduler_claim_polls_total{result="empty"}` is the idle polling load; `jobscheduler_worker_wakeups_total` shows the herd. If notifications silently stop (a pooler change, a network policy), pickup latency returns to the poll interval, so `job_pickup_latency_seconds` is where it shows up.

### Workflows (DAGs of jobs)

`POST /workflows` submits a set of steps with dependencies; a step runs only after **all** the steps it depends on have succeeded. Each step is an ordinary job (same leases, heartbeats, retries and fencing), so a worker needs nothing new. Design and failure model: [DESIGN.md section 22](DESIGN.md#22-workflows-dags-of-jobs).

**What to know before using it.**
- **Limits:** at most 200 steps per workflow and 50 dependencies per step, no cycles (rejected with the cycle path). The graph is fixed at submission: no conditional branches, loops or dynamic fan-out, and steps do not pass data to each other (use your own storage).
- **Failure is fail-fast.** A step that dies or fails permanently cancels everything downstream at once (`cancelled`, with `last_error` naming the failed step); independent branches still run and the workflow ends `failed`. A retrying step is not a failure: its dependents wait. `POST /jobs/{id}/replay` on the dead step revives the downstream steps that were cancelled because of it. `POST /workflows/{id}/cancel` stops everything not yet started; running steps finish.
- **Backpressure applies to the root steps only.** Waiting steps are not backlog (they cannot run yet), so a workflow can release a burst later that `max_backlog` did not see at submit time. The 200-step cap bounds it.
- **Idempotency:** `idempotency_key` covers the whole workflow; a retry returns the same one (`200`), even while the queue is full.
- **A released step starts with a fresh `run_at`**, so waiting for parents is not counted in pickup latency or `oldest_ready_job_age`.

**What it costs (measured, one shared machine).** Workflow steps ran at about half the throughput of plain jobs (median 0.46 of the same run's plain figure; the benchmark does not separate the extra writes per step from the limited parallelism of random DAGs). Between steps the worker looks again immediately, so a hop took about 8 ms; without that it would wait for the next poll (about 250 ms with 4 workers on a 1 s poll). Plain jobs pay almost nothing for the feature existing. Numbers and the one regression found on the way: DESIGN section 22.

**Watching it.** `jobscheduler_queue_depth{status="waiting"}` counts steps held back by dependencies (they are not ready, so they are not in `oldest_ready_job_age_seconds`); `jobscheduler_workflows_submitted_total{created}` and `jobscheduler_workflow_steps` describe submissions. A workflow stuck `running` with nothing pending or running means a step is `retrying` with a long backoff or `waiting` on one; `GET /workflows/{id}` shows which.

**Resetting a dev database:** `TRUNCATE jobs` is refused (the edge table references it); use `TRUNCATE jobs CASCADE`.

**Schema change.** Migration 8 widens the status CHECK (`NOT VALID` then `VALIDATE`, so no long lock), adds columns, an edge table and one trigger. Adding the nullable columns is instant; the `down` migration deletes workflow rows. Old workers and APIs that predate it never touch the new statuses, so a rolling deploy is safe: roll the migration first, then the binaries.

### Webhooks: job events through the outbox

A job submitted with `"emit_events": true` (also accepted by `POST /workflows`, where it applies to every step) writes an event when it reaches a final state: `job.succeeded`, `job.failed`, `job.dead` or `job.cancelled`. A retry is not an event. The event row is written by a database trigger **in the same transaction as the status change**, so an event exists if and only if the change committed; a relay then delivers it to the tenant's webhooks. Design, failure model and what it costs: [DESIGN.md section 23](DESIGN.md#23-the-transactional-outbox-webhooks-and-enqueue-in-your-transaction).

**Tenant side.**
- `POST /webhooks` with `{"url": "https://...", "events": ["job.dead"]}` (`events` empty means all) returns the endpoint **and its signing secret, once**. `GET /webhooks`, `GET /webhooks/{id}`, `PATCH /webhooks/{id}` (`{"enabled": false}` stops new events being written for it) and `DELETE /webhooks/{id}` (its queued events go with it). At most 10 endpoints per tenant.
- `GET /webhooks/{id}/deliveries?status=dead|pending|delivered` shows each event's attempts and `last_error`. `POST /webhooks/{id}/redrive` puts every dead event of that endpoint back to pending with a fresh attempt budget.
- Each delivery is `POST` of JSON `{"id", "type", "created_at", "data": {"job_id", "queue", "job_type", "status", "attempts", "last_error", "workflow_id", "step", "finished_at"}}` (never the job's own payload) with headers `X-Webhook-Id` (the event id), `X-Webhook-Event`, `X-Webhook-Attempt` and `X-Webhook-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<body>")>`. Verify the signature (constant-time) and reject timestamps more than a few minutes old; `outbox.Verify` is the reference implementation. Answer 2xx quickly and do the work asynchronously: anything else, a timeout or a redirect is a failure and is retried.
- **Delivery is at least once and unordered.** A relay that dies after your endpoint answered but before the acknowledgement is written delivers again, and events of one job can arrive out of order (a replayed job emits `failed` and later `succeeded`). **Deduplicate on `X-Webhook-Id`.** After `OUTBOX_MAX_ATTEMPTS` (10: roughly 45 to 85 minutes with the default jittered backoff) the event is dead-lettered and waits for a redrive.
- Jobs created by a cron schedule do not emit events yet (the schedule has no `emit_events`).

**Operator side.** The relay runs inside every scheduler replica (`OUTBOX_RELAY`, default on); `SKIP LOCKED` gives each replica its own rows, so no leader is needed and more replicas add delivery capacity. Settings: `OUTBOX_CONCURRENCY` (32 deliveries in flight per replica), `OUTBOX_TIMEOUT` (10 s per request), `OUTBOX_MAX_ATTEMPTS`, `OUTBOX_BACKOFF_BASE` / `OUTBOX_BACKOFF_CAP`, `OUTBOX_POLL` (idle poll, 1 s: this is the delivery latency floor), `RETENTION` (delivered and dead events are deleted after it; shared with jobs). Helm: the `outbox:` block. The scheduler's pool is 5 connections; delivered events are acknowledged in batches (one statement per batch), so the pool is rarely the limit.

- **SSRF guard.** A webhook URL is tenant input, and the relay is a server that will connect to it. Registration requires `https` and no credentials; delivery refuses, **at dial time, after DNS**, any loopback, private (RFC 1918, `fc00::/7`), link-local (this includes the cloud metadata address 169.254.169.254), carrier-grade NAT, multicast or unspecified address, ignores `HTTP(S)_PROXY`, and does not follow redirects. `WEBHOOK_ALLOW_PRIVATE=true` (Helm `outbox.allowPrivateWebhooks`) lifts all of it for local demos and logs a warning at startup; never set it in production.
- **Kubernetes NetworkPolicy.** With `networkPolicy.enabled` the default-deny posture blocks the relay's egress, so every delivery would time out. `networkPolicy.webhooks.enabled=true` adds a scheduler-only rule allowing the internet on 443 with the private, link-local (metadata) and carrier-grade NAT ranges excluded, which is the network-level half of the SSRF defence (the relay's dial-time check is the other). It is off by default because it opens egress, and `helm install` prints a warning when the relay is on without it. The rendering is tested; **delivery through that rule on a real cluster was not run**.
- **The secret is stored in the clear** (the relay must read it to sign), unlike API keys, which are hashed. Anyone with read access to the database can forge a tenant's webhooks. Encrypt it with a KMS-held key if that matters in your threat model.
- **A hung receiver costs delivery slots.** Each attempt holds one of the relay's slots for up to `OUTBOX_TIMEOUT`, and there is no per-endpoint cap. The harm is bounded (a failed row is rescheduled behind the older rows that are due, and `TestHungEndpointDelaysOthersByAtMostItsTimeout` pins that) but not zero; the fix, if it matters, is a per-endpoint concurrency limit.
- **Alerts:** `OutboxRelayLagging` (a *due* event has waited over 2 minutes: the relay is down or too slow; events waiting out a retry backoff are not due, so one broken receiver does not trip it) and `WebhookEventsDeadLettered`. Both use [webhook-delivery.md](runbooks/webhook-delivery.md). Metrics: `jobscheduler_outbox_deliveries_total{result}`, `jobscheduler_outbox_delivery_duration_seconds`, `jobscheduler_outbox_events{status}` and `jobscheduler_outbox_oldest_due_seconds` (leader-only gauges), `jobscheduler_outbox_retention_deleted_total`.
- **Schema change.** Migration 9 adds `jobs.emit_events` (a constant default, no table rewrite), two tables and one trigger. The `down` migration drops the events and endpoints. A rolling deploy is safe in this order: migration, then API and scheduler. Old binaries never set the flag.
- **What it costs plain jobs.** The trigger's condition is evaluated on every status change even for jobs that did not opt in: a median of about 8 µs per status change on a bare in-transaction update (slower in 9 of 10 paired rounds), roughly 1 to 2% of a real completion, below what whole-fleet throughput can resolve here. **What it costs the relay:** one replica at the defaults (concurrency 32, pool of 5) delivered about 1,800 events per second to a receiver that answers at once (590 before the acks were group-committed; `jobscheduler_outbox_ack_batch_size` shows the batches). If most of your jobs emit events, run more scheduler replicas or raise `scheduler.maxConns`. Numbers and method: DESIGN section 23.

**Try it locally (Compose).** The local stack sets `WEBHOOK_ALLOW_PRIVATE=true` so the bundled receiver, which is a private address, works (Helm defaults to false):
```bash
make up && make key                                    # prints an API key
export JOBCTL_API_KEY=...                              # and JOBCTL_URL if the API is not on :8080
./bin/jobctl webhook create -url http://sink:9090/     # prints the signing secret ONCE
SINK_SECRET=whsec_... docker compose -f deploy/docker/docker-compose.yml up -d --force-recreate sink
./bin/jobctl submit -type noop -emit-events
curl -s localhost:9099/stats                           # received, distinct, duplicates, bad_signatures
./bin/jobctl webhook deliveries <webhook-id>
```
`make smoke` and `make chaos-docker` do this themselves; the sink's `SINK_DELAY` (and `jobctl webhook-sink -fail-rate`) make a receiver slow or flaky on purpose. `make down` removes it.

**Enqueue in your own transaction.** The other half of the pattern, for an application that shares this database: `Store.EnqueueTx(ctx, tx, job)` inserts the job inside the caller's transaction, so the application's own rows and the job commit together or not at all. Call `Store.Announce(job)` after the commit to wake idle workers at once (otherwise they find it at their next poll).

### The Tenant operator: tenants as Kubernetes resources

Optional, Kubernetes only (`operator.enabled=true`; design in [DESIGN section 24](DESIGN.md#24-the-tenant-operator-a-kubernetes-controller), troubleshooting in [runbooks/tenant-operator.md](runbooks/tenant-operator.md)). A `Tenant` resource becomes a Secret holding an API key, that key registered in the database, and the tenant's queue limits. The operator connects to the **same database** as the API (`DATABASE_URL`, 3 connections) and needs the Kubernetes API.

- **Install:** `helm upgrade --install ... --set operator.enabled=true`. It installs the `tenants.jobscheduler.dev` CRD (in `templates/`, so upgrades update it; `helm.sh/resource-policy: keep`, so uninstalling the chart leaves it and every Tenant in place: deleting a CRD deletes all Tenants, and their finalizers would revoke real keys), a 2-replica Deployment with leader election, and a least-privilege Role. `operator.scope: namespace` (default) watches one namespace with a Role that lets it `get`, `create` and `delete` Secrets there and nothing else; `cluster` uses a ClusterRole (the same verbs on Secrets in every namespace).
- **Network policy:** with `networkPolicy.enabled` the chart refuses to render until `networkPolicy.kubeApi.cidr` is set (`kubectl get endpoints kubernetes`): default-deny would otherwise silently cut the operator off from the Kubernetes API.
- **Day to day:** `kubectl get tenant` shows `Ready`, the effective tenant id, how many limits are applied and the Secret name. A key is delivered in the Secret (`apiKey`); **delete the Secret to rotate** (the operator does not watch Secrets, so it notices at its next resync, 10 minutes by default; touch the Tenant to make it immediate, see the runbook): the new key is registered first and, by default, the old one is revoked in the same reconcile, a moment later, so there is **no overlap window**: a consumer that read the key into an environment variable must be restarted, and one that mounts the Secret as a volume sees the change only after the kubelet's next sync (up to about a minute), during which its old key returns 401. **Set `spec.rotationGracePeriod` (for example `10m`, at most `168h`) to keep the old key working that long**: `status.retiringKeys` shows how many keys are still on their way out, and each is revoked about a second after its window ends. Size the window to the slowest consumer (a mounted Secret needs about a minute; a pod that reads the key at start needs a restart) and keep it short, because a leaked key stays valid until it ends. Deleting a `Tenant` revokes its keys, removes its limit rules and deletes the Secret; `deletionPolicy: Retain` keeps all three.
- **It owns the tenant's limits.** A rule added with `jobctl limits set` for a tenant that has a `Tenant` resource is deleted at the next resync (`operator.resync`, default 10 minutes). Keys made with `jobctl create-key` are not touched (only keys the operator named `k8s/<namespace>/<name>` are rotated), but they are revoked when the Tenant is deleted with `Revoke`.
- **What it does not manage:** webhook endpoints, schedules, and the shared `*` limit rule. Use the API and `jobctl` for those.
- **Alert:** `TenantReconcileErrors` (reconciles failing for 15 minutes). Conditions the user must fix (a tenant id conflict, a Secret the Tenant did not create, a revoked key) are not errors: they are `Ready=False` with a `reason`, read with `kubectl get tenant -o yaml`.

### Plan cache mode (a trap for fresh workers)

Every pooled connection runs with `plan_cache_mode=force_custom_plan` (set in [pool.go](../internal/queue/pool.go); a `plan_cache_mode` in `DATABASE_URL` wins). Without it, a worker that had been idling against an empty `jobs` table could cache a generic plan that was catastrophic once a burst arrived: measured, a 60,000-job burst took a median of 61 s instead of 29 s on freshly started workers, with Postgres at about 400% CPU and the workers idle. **Symptom to recognise:** after a deploy or scale-out, a burst drains slowly for 30 to 60 s while `pg_stat_activity` shows a few active backends and Postgres CPU is high but worker CPU is not; it ends abruptly (when autovacuum next analyzes `jobs`). Cost of the fix: statements are planned on every execution. At the measured scale that is not visible (the fixed runs match the warm baseline), and `jobs` statements are simple. Other tools you point at the same database are unaffected. See [DESIGN.md section 20](DESIGN.md#20-the-cached-plan-trap-found-by-investigating-uneven-burst-claims).

### Lease length

Longer leases mean slower crash recovery (a dead worker's jobs wait up to lease + reap interval); shorter leases mean more heartbeat traffic and more false reclaims under GC pauses or CPU throttling. 30s is a sane default. Keep `heartbeat <= lease/3` (enforced at startup).

## What breaks first

In the order you will hit them as load grows. The measured numbers come from the README's Performance section (`scripts/perf-collect.sh`, one 12-CPU WSL2 box, durable Postgres); they vary between runs.

1. **Postgres commit rate (about 1,000 to 3,300 jobs/s on that box, peaking at 4 worker containers and then falling).** Each job costs three durable writes: INSERT, claim UPDATE (batched), completion UPDATE (one per job). Completion is the dominant cost: throughput tracked the commit rate, and adding workers past 4 gave diminishing returns. **Mitigations, in order:** [batch completions](#completion-batching) (implemented, opt-in: +51% at 8 workers, with the fence applied per row); faster storage and a bigger instance; `synchronous_commit=off` for this database if you can tolerate losing the last few ms of commits (acceptable here because loss of a *completion* only causes a re-run, never a lost job, but a lost *enqueue* would be a lost job: use it only after weighing that); then sharding queues or tenants across databases.
2. **Dead tuples and vacuum.** Every job produces about 3 row versions, plus one per heartbeat. `status` and `locked_until` are in index predicates or keys, so these updates are not HOT. If autovacuum falls behind, the partial claim index fills with dead entries and claim latency climbs. Migration `000006` already makes autovacuum aggressive on `jobs`. Watch `n_dead_tup` and `last_autovacuum`; keep `RETENTION` short. This is the failure that looks like "the queue got slow for no reason".
3. **Connections** (see sizing). Symptoms: `too many clients`, API 503s, workers logging `claim failed`.
4. **Claim contention.** `SKIP LOCKED` avoids blocking, but every worker scans the head of the same index. Batch claiming amortises round trips. At very high worker counts, split queues (each queue has its own index range) or tenants across databases.
5. **Poll latency vs idle load.** Pickup latency when idle is up to `WORKER_POLL_INTERVAL`. Lowering it raises idle query load (workers x 1/interval). `WORKER_NOTIFY` (see [Wake-up notifications](#wake-up-notifications)) removes most of the idle latency without polling faster, at the cost of one connection per worker.
6. **Strict priority starvation.** Higher priority always runs first, so a steady stream of high-priority jobs starves low-priority ones. Priority aging is not implemented.
7. **Table size.** Retention keeps it bounded. If you need long retention, partition by `finished_at` (note the cost: unique idempotency keys across partitions, and `SKIP LOCKED` on a partitioned table needs care).

### Limits of the design (by choice)

- Throughput is bounded by **one Postgres primary**. This is the price of the simplicity and the transactional guarantees. If you need hundreds of thousands of jobs/s, use a log-based system (Kafka) and accept losing queryable state.
- **At-least-once only.** Duplicate execution is possible after crashes and lost leases; handlers must be idempotent.
- Handlers are **in-process Go functions**. There is no sandboxing; a handler can OOM its worker (the attempt budget stops a poison job from crash-looping).
- The advisory-lock election needs a **session-mode** connection.
- **Fairness is per-queue rules, not weighted shares.** Per-tenant concurrency caps, dispatch rate limits and submit backpressure exist (see "Limits and backpressure"), but groups get an equal chance, not configurable weights, and the API itself has no request-rate limit.

## Day-2 operations

### Deploying

Migrations run first (Helm hook Job; `PreSync` under Argo CD) and must be **backward compatible with the previous app version** (rolling deploys run old and new code side by side): add columns and tables in one release, start using them in the next, drop in a third (expand/contract). The migration Job failing blocks the upgrade, by design.

Rollback is `git revert` of the tag commit (Argo CD) or `helm rollback`. Down migrations exist and are tested (`TestMigrationsUpDownUp`), but rolling the schema back under load is rarely what you want; prefer rolling forward with a fix.

During a rolling worker deploy, a new job `type` can briefly be claimed by an old worker that does not know it. That job goes to `failed` ("no handler registered") and is replayable. If you add job types often, deploy workers before producers.

### Backups and restore

Postgres is the only state; back it up with your normal tooling (base backups plus WAL for point-in-time recovery). After a restore to an earlier point: jobs finished after the restore point run again (at-least-once; idempotent handlers make this safe), cron `next_fire_at` is restored with the data, and `fire_all`/`fire_once` schedules catch up per their policy. The idempotent fire key stops any slot fired both before and after the restore point from creating a second job, as long as the earlier job row still exists.

### Everyday queries

```sql
-- Backlog and oldest waiter per queue
SELECT queue, count(*), now() - min(run_at) AS oldest FROM jobs
WHERE status IN ('pending','retrying') AND run_at <= now() GROUP BY 1;

-- What is running, and for how long?
SELECT id, type, locked_by, attempts, now() - updated_at AS since_heartbeat FROM jobs WHERE status='running' ORDER BY updated_at;

-- Dead jobs by error
SELECT type, left(last_error,100), count(*) FROM jobs WHERE status IN ('dead','failed') GROUP BY 1,2 ORDER BY 3 DESC;

-- Vacuum health
SELECT n_live_tup, n_dead_tup, last_autovacuum FROM pg_stat_user_tables WHERE relname='jobs';
```

### Security notes

API keys are 256-bit random values stored as SHA-256 hashes; the plaintext is shown once. The tenant always comes from the key. Pods run non-root with read-only filesystems, dropped capabilities, no service-account token, and default-deny NetworkPolicies. Submission payloads are capped at 1 MiB. There is no API request-rate limit and no key expiry yet (queue backlog limits bound queue growth, see below). Rotate by creating a new key and revoking the old (`UPDATE api_keys SET revoked_at = now() WHERE ...`).

## Failure matrix

| Failure | What happens | Recovery |
|---|---|---|
| Worker crash / OOM / node loss | Its jobs wait out the lease, then another worker's reaper re-queues them. Attempt consumed. | Automatic (lease + reap interval, about 30-40s by default) |
| Worker paused, then resumes after losing its lease | Heartbeat gets "lease lost", the handler context is cancelled, its result is discarded | Automatic; the new owner's result stands |
| Handler hangs | Per-job timeout cancels its context, then retry | Automatic |
| Poison job that kills the process | Stops after `max_attempts`, then `dead` | Fix the handler, replay |
| Postgres down | API 503; workers cannot claim or record; running handlers continue but results may be lost to lease expiry | Restore Postgres; jobs re-run (see [database-down.md](runbooks/database-down.md)) |
| Scheduler leader dies | A standby takes over within the election retry interval; missed slots follow the misfire policy | Automatic |
| Two schedulers overlap | Row locks and idempotent keys still give one job per slot | Automatic |
| Rolling deploy | SIGTERM drains jobs; API drains via readiness | Automatic |
| Webhook receiver down or slow | Events are retried with backoff, then dead-lettered after `OUTBOX_MAX_ATTEMPTS`; nothing is lost | Fix the receiver, `POST /webhooks/{id}/redrive` (see [webhook-delivery.md](runbooks/webhook-delivery.md)) |
| Operator down | New Tenants are not provisioned and deletes wait on their finalizer; nothing already provisioned stops working (keys and limits live in the database) | Restore the operator; the backlog is processed. A standby takes over a dead leader in about 17 to 21 s (measured) |
| Database unreachable while provisioning a Tenant | The Tenant reports `ProvisioningFailed` and retries with backoff; the key Secret already exists and is reused, so the same key is registered once the database is back | Automatic (see [tenant-operator.md](runbooks/tenant-operator.md)) |
| Relay (scheduler) dies mid-delivery | Its leased rows become due when the lease runs out and another relay delivers them: possibly a duplicate, never a loss | Automatic; receivers deduplicate on `X-Webhook-Id` |
| Clock skew between machines | No effect: all comparisons use the database clock | n/a |

## Metrics caveats

Found by looking at real dashboards during chaos runs:

- **Create fixed-label counters at zero.** `rate()` and `increase()` cannot see the jump from "series does not exist" to its first value. A counter born at its first increment hides that first event: this once made the first crash recovery on every worker invisible, so `WorkerCrashesDetected` would have missed it. `metrics.New()` now pre-creates `jobs_reaped_total` and `scheduler_fires_total`. Counters with **dynamic labels** (retries per job type, rejections per queue) cannot be pre-created; alert on sustained rates, never on a single event.
- **A new series is under-reported in its first window.** The same mechanism: a series that appears at its first increment hides it from `rate()`, and a 20 s window takes 20 s to fill. Workers now pre-create `jobs_claimed_total`, the pickup histogram and the `succeeded` duration series for their queues and job types at startup (`metrics.workerObserver.Prime`). The other outcomes stay lazy to keep cardinality down, so the first failure of each type on each worker is still invisible to `rate()`.
- **Scrape-based metrics are blind in a crash storm.** A container that lives less than one scrape interval is never scraped, so worker-side counters under-report while containers are killed every few seconds. The Compose stack scrapes the app targets every 5 s; production at 15 to 30 s is fine for normal crashes.
- **`claim_polls_total` counts queries, not jobs.** An idle worker contributes `result="empty"` polls even with nothing to do; that is the point (it is the idle load). With notifications on, a hint-triggered wake-up that loses the race is also an empty poll, so the empty-poll rate can exceed `workers / poll interval` during bursts of announced jobs.
- **Histogram quantiles above the top finite bucket are interpolated.** The pickup-latency buckets end at 30, 60 and 300 s, so a 47 s wait shows as a "60 s p99". The SLO is defined at 30 s, where the buckets are exact; use `oldest_ready_job_age_seconds` for long waits.
- **Database-derived gauges are sampled coarsely.** `queue_depth` and `oldest_ready_job_age_seconds` come from the scheduler leader's collector (cached 5 s) and are scraped every 5 s, so they appear in steps about 10 s wide.

## Kubernetes: verified behaviour and caveats

Everything here was observed on a real cluster (`make k8s-verify`, `make argocd-verify`); the caveats are the ones that surprised me.

**Install and migrations**
- With a real database the migration is a `pre-install`/`pre-upgrade` hook Job: it runs before the new pods roll out and blocks the upgrade if it fails (Argo CD runs it as `PreSync`).
- With the in-cluster **demo** Postgres it is a plain per-revision Job instead. A post-install hook *deadlocks* `helm install --wait` there (KEDA cannot be Ready until the table exists, and the hook only starts after the wait succeeds).
- `jobctl migrate up` waits up to 90 s for the database, so a migration that starts before Postgres accepts connections retries instead of failing.

**KEDA**
- Scale-up doubles replicas every 30 s up to the max (observed 2 -> 4 -> 8); scale-down removes 2 pods per minute after a 5-minute stabilization window (observed 8 -> 6 -> 4 -> 2). Both are the HPA behavior in `templates/keda.yaml`.
- `keda.cooldownSeconds` only applies when `minReplicaCount` is 0. With a minimum above zero KEDA hands scaling to an HPA and ignores it (and warns), so the chart only renders it for scale-to-zero.
- **The database host in the connection string must be resolvable from KEDA's namespace** (use the namespace-qualified service name, as the demo secret does). KEDA's operator runs elsewhere and queries the database itself.
- **KEDA caches the resolved secret when it builds the scaler.** After rotating `DATABASE_URL`, restart the `keda-operator` deployment (or touch the ScaledObject); it does not notice the change on its own.

**Rollouts and shutdown**
- `kubectl rollout status` returns as soon as the *replacement* pods are Ready (it returned in 5 s while 12 jobs of 40 s were still draining). Old pods stay `Terminating` for up to `terminationGracePeriodSeconds`. Do not use it to conclude that draining finished.
- `kubectl delete pod --force --grace-period=0` is **not** a crash: the kubelet still sends SIGTERM and waits about 2 s, which absorbed short jobs completely. To simulate an OOM kill, stop the container immediately (`crictl stop -t 0`).
- A job whose `timeout_seconds` exceeds `worker.maxJobTimeoutSeconds` cannot finish across a deploy: at the grace deadline the old worker cancels it and **releases** it (attempt refunded, nothing lost), and it restarts from the beginning on a new pod. Keep job timeouts at or below the maximum, or such jobs restart on every deploy.

**Node maintenance**
- `kubectl drain` waits on the PodDisruptionBudgets (`Cannot evict pod as it would violate the pod's disruption budget`, retried every 5 s). That is the budget working, not a fault.
- After `uncordon`, pods do **not** move back; the topology-spread constraint is soft and only applies at scheduling time. Use the descheduler, or the next rollout, to rebalance.
- The demo Postgres uses a node-local volume, so its node cannot be drained. A real database is outside the cluster.

**NetworkPolicy**
- Default-deny covers every pod carrying the release labels, including the demo Postgres, which therefore needs an explicit allow (the chart adds one, including KEDA's namespace). A policy that is *missing* such an allow looks healthy until the first restart: **existing connections survive a new policy and new ones are refused**. Always test by restarting the pods (`make k8s-verify` does).
- With an external database the only database rule is the egress CIDR; whatever protects the database itself is outside the chart.

**GitOps (Argo CD)**
- The `AppProject` whitelist covers every kind the chart renders (verified). A new kind in the chart needs a matching entry or the sync is rejected.
- `ignoreDifferences` on `/spec/replicas` is what stops Argo CD fighting the HPA and KEDA. Manual edits of anything else are reverted within seconds (self-heal), and rollback is `git revert`.

## Limits and backpressure

Protect the system from a noisy tenant, protect a downstream service from being overrun, and stop a backlog growing without bound. Rules are per `(queue, tenant)`; `*` means "every tenant on this queue without a rule of its own" (a shared allowance).

```bash
# Tenant "acme" on queue "default": at most 20 running at once, 50 jobs/second (burst 100),
# and reject submissions with 429 once 10,000 jobs are waiting.
jobctl limits set -queue default -tenant acme -max-running 20 -rate 50 -burst 100 -max-backlog 10000

# Protect a third-party API: everyone on the "emails" queue shares 10 jobs/second.
jobctl limits set -queue emails -rate 10 -burst 10

jobctl limits list
jobctl limits delete -queue emails            # (-tenant defaults to "*")
```

`jobctl limits` talks to the database (`DATABASE_URL`), like `create-key`. Changes apply within about 2 seconds.

**Choosing values**

- `max_running`: the downstream's safe concurrency for that tenant, or the share of your total worker slots you are willing to give them. It cannot exceed what workers can actually run.
- `rate_per_second` / `burst`: the downstream's published rate limit. `burst` is how much a quiet tenant may do at once; the bucket never holds more than `burst`, so idling does not bank unlimited credit. A retried job spends a token again, because it hits the downstream again.
- `max_backlog`: roughly `rate you can drain x the delay you accept`. Producers must honour `Retry-After` (5s) and retry with the **same** `idempotency_key`; a retry of an already accepted job returns it instead of 429.

**How to tell throttling from a capacity problem.** A deliberate limit shows as a large backlog for one tenant while workers have idle slots (`running` below total concurrency), and `jobscheduler_submissions_rejected_total` rising for 429s. See [queue-backlog.md](runbooks/queue-backlog.md#if-the-cause-is-limits-throttling-or-backpressure-rather-than-capacity).

**Costs to know about**

- Claims for a *limited* scope are serial (one short transaction at a time per rule). Fine for restraining a tenant; not a way to describe your entire capacity.
- Backlog counts are cached for 1s, so with N API replicas the real backlog can overshoot `max_backlog` by what the others admit within a second.
- Jobs whose lease expired but are not yet reaped still count as running, so a crashed worker briefly lowers a capped tenant's effective concurrency.
- Cron fires are not subject to `max_backlog`.
