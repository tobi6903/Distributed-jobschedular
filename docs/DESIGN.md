# Distributed Job Scheduler: Design

Status: **implemented (phases 0 to 7).** The design below is what was built; section 17 records where the build departed from the original plan and why, and section 16 is now the list of decisions taken.

A Postgres-backed job queue and scheduler in Go. Clients submit immediate, delayed or cron jobs over HTTP. A fleet of worker processes executes them.

## 1. Goals and non-goals

**Guarantees**

| Guarantee | How it is met |
|---|---|
| At-least-once execution | A job leaves `running` only through a fenced transition. If a worker dies, its lease expires and the job is retried. |
| No job lost | Enqueue is a durable Postgres INSERT. Every state transition is a committed UPDATE. There is no in-memory-only state. |
| No concurrent execution | Claiming uses `FOR UPDATE SKIP LOCKED`, and a lease (`locked_by`, `locked_until`) is held for the whole run. A fencing token stops stale workers from writing results. |
| Crash recovery | Heartbeats extend the lease. A reaper returns expired leases to the queue. |
| Retries with backoff | Exponential backoff with jitter, bounded by `max_attempts`, then `dead`. |
| Graceful shutdown | On SIGTERM a worker stops claiming and drains in-flight jobs. |

**Honest caveat.** "No concurrent execution" is only strictly true while leases are honoured. A paused worker (GC, VM freeze) can keep running a handler after its lease expires and the job was reclaimed. The fencing token guarantees only one result is recorded. It cannot un-run side effects. Handlers must therefore be idempotent. This is the standard at-least-once contract, and DESIGN calls it out rather than hiding it.

**Non-goals (for now):** exactly-once side effects, workflow/DAG orchestration, cross-region replication, job cancellation by API, and sub-10ms pickup latency.

## 2. Architecture

```mermaid
flowchart LR
    C[Client] -->|POST /jobs, API key| API[cmd/api]
    API -->|INSERT| PG[(Postgres 16)]
    SCH1[cmd/scheduler replica 1<br/>leader] -->|INSERT due cron jobs| PG
    SCH2[cmd/scheduler replica 2<br/>standby] -.->|advisory lock attempt| PG
    W1[cmd/worker 1] -->|claim / heartbeat / complete| PG
    W2[cmd/worker N] -->|claim / heartbeat / complete| PG
    CTL[cmd/jobctl] -->|HTTP| API
```

Postgres is the single source of truth and the only coordination mechanism. API servers and workers are stateless and horizontally scalable. The scheduler is the one component that needs leader election (Phase 4).

**Why Postgres and not Redis, Kafka or SQS?**
- Enqueue can happen in the same transaction as business writes. That is the basis of the outbox pattern, and Redis or SQS cannot offer it.
- Durable by default. Redis needs AOF tuning to avoid losing acknowledged jobs.
- Rich querying: list by status, tenant, or age, and replay dead jobs with plain SQL.
- Operationally one fewer system.
- Cost: throughput ceiling and vacuum pressure (section 9). Fine for thousands of jobs/sec, not hundreds of thousands.

## 3. Job state machine

States: `pending`, `running`, `succeeded`, `failed`, `retrying`, `dead`.

| State | Meaning | Claimable? | Terminal? |
|---|---|---|---|
| `pending` | Submitted, waiting for `run_at`. Delayed jobs are just `pending` with a future `run_at`. | yes, when `run_at <= now()` | no |
| `running` | Claimed by a worker holding a lease. | no (until the lease expires and the reaper moves it) | no |
| `succeeded` | Handler returned nil. | no | yes | 
| `retrying` | An attempt failed or its lease expired, attempts remain, waiting for backoff `run_at`. | yes, when `run_at <= now()` | no |
| `failed` | Handler returned a **permanent** (non-retryable) error, or the job type is unknown. | no | yes, replayable |
| `dead` | Retries exhausted (`attempts >= max_attempts`). This is the dead-letter state. | no | yes, replayable |

`pending` and `retrying` are both "waiting to run". They are separate so dashboards can tell fresh work from work that already failed once.

```mermaid
stateDiagram-v2
    [*] --> pending: POST /jobs
    pending --> running: claim (attempts++)
    retrying --> running: claim (attempts++)
    running --> succeeded: handler ok
    running --> retrying: error, attempts < max (run_at = backoff)
    running --> dead: error, attempts >= max
    running --> failed: permanent error
    running --> retrying: lease expired, attempts < max (reaper)
    running --> dead: lease expired, attempts >= max (reaper)
    failed --> pending: replay
    dead --> pending: replay
    succeeded --> [*]
```

**Rules**
1. `attempts` is incremented at **claim** time, not at failure time. A job that crashes its worker (OOM, panic that kills the process) still consumes an attempt, so a poison-pill job cannot crash-loop forever.
2. Every transition out of `running` is fenced: `WHERE id = $1 AND status = 'running' AND locked_by = $2 AND attempts = $3`. If it affects 0 rows, the worker has lost its lease and must discard its result.
3. Replay resets `attempts = 0`, `run_at = now()`, `status = 'pending'`, and keeps `last_error` for history until the next failure overwrites it.
4. `succeeded` has no outgoing edges. It is deleted later by the retention reaper.

## 4. Schema

All timestamps are `timestamptz`. All time comparisons use the database clock (`now()`), never worker clocks, so clock skew between machines cannot cause early or late claims.

```sql
-- 000001_create_jobs.up.sql
CREATE TABLE jobs (
    id               uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id        text        NOT NULL,
    queue            text        NOT NULL DEFAULT 'default',
    type             text        NOT NULL,                  -- handler registry key
    payload          jsonb       NOT NULL DEFAULT '{}',
    status           text        NOT NULL DEFAULT 'pending'
                     CHECK (status IN ('pending','running','succeeded','failed','retrying','dead')),
    priority         smallint    NOT NULL DEFAULT 0,        -- higher runs first
    run_at           timestamptz NOT NULL DEFAULT now(),
    attempts         integer     NOT NULL DEFAULT 0,
    max_attempts     integer     NOT NULL DEFAULT 5 CHECK (max_attempts >= 1),
    locked_by        text,
    locked_until     timestamptz,
    idempotency_key  text,
    last_error       text,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    finished_at      timestamptz,
    -- a running job must hold a lease; a job in any other state must not
    CONSTRAINT lease_iff_running CHECK (
        (status = 'running' AND locked_by IS NOT NULL AND locked_until IS NOT NULL)
        OR (status <> 'running' AND locked_by IS NULL AND locked_until IS NULL)
    ),
    -- idempotency is scoped per tenant; NULL keys never collide
    CONSTRAINT jobs_idempotency_uq UNIQUE (tenant_id, idempotency_key)
);

-- Hot path: claim. Partial, so it stays small however many finished rows exist.
CREATE INDEX jobs_claim_idx ON jobs (queue, priority DESC, run_at, id)
    WHERE status IN ('pending', 'retrying');

-- Reaper: find expired leases.
CREATE INDEX jobs_lease_idx ON jobs (locked_until) WHERE status = 'running';

-- Retention reaper + stats on finished rows.
CREATE INDEX jobs_finished_idx ON jobs (finished_at)
    WHERE status IN ('succeeded', 'failed', 'dead');

CREATE TABLE api_keys (
    key_hash    bytea       PRIMARY KEY,                     -- sha256(key)
    tenant_id   text        NOT NULL,
    name        text        NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    revoked_at  timestamptz
);
```

Added by later migrations (incremental, each with a tested down migration): `timeout_seconds` (000002, Phase 3), the `schedules` table (000003, Phase 4), `traceparent` on `jobs` (000004, Phase 5), a partial index for the DLQ-size metric (000005), and per-table autovacuum settings (000006).

**Deviations from your column list (please confirm):**
- Added `type`. The handler registry needs a key to dispatch on.
- Added `tenant_id`, plus `finished_at` for retention.
- `idempotency_key` is unique **per tenant**, not globally. A global unique would let one tenant probe or block another's keys.
- `status` is `text` with a CHECK constraint, not a Postgres enum. `ALTER TYPE ... ADD VALUE` is awkward inside migrations, and a CHECK is trivial to change.
- `api_keys` stores a SHA-256 hash. Keys are 256-bit random values, so a slow hash such as bcrypt adds nothing.

## 5. The claim query

One statement, no explicit transaction, no row lock held while the job runs.

```sql
WITH picked AS (
    SELECT id
    FROM jobs
    WHERE queue = $1
      AND status IN ('pending', 'retrying')
      AND run_at <= now()
    ORDER BY priority DESC, run_at, id
    LIMIT $2                      -- batch size
    FOR UPDATE SKIP LOCKED
)
UPDATE jobs j
SET status       = 'running',
    locked_by    = $3,            -- worker id (hostname + pid + random suffix)
    locked_until = now() + make_interval(secs => $4),   -- lease duration
    attempts     = j.attempts + 1,
    updated_at   = now()
FROM picked
WHERE j.id = picked.id
RETURNING j.id, j.tenant_id, j.queue, j.type, j.payload, j.attempts, j.max_attempts, j.locked_until;
```

**Why this works**
- `FOR UPDATE SKIP LOCKED` makes concurrent claimers skip rows another transaction has locked, instead of waiting. N workers claim disjoint sets with no blocking.
- The row lock lives only for the single statement. The durable claim is the `status = 'running'` plus lease columns, which is why a job can run for an hour without holding a connection or transaction open (a long transaction would also block vacuum).
- `ORDER BY` matches the index, so the claim is an index scan that stops after `LIMIT` rows.
- The CTE locks, then updates, atomically. There is no read-then-write race.

**Decisions and caveats**
- **One queue per claim call.** `queue = ANY($1)` would force a merge or sort across queues and defeat the index ordering. A worker with several queues polls them in configured order, which gives simple strict queue priority.
- **Strict priority can starve low-priority work.** Aging is not implemented. Documented tradeoff. (Tenant-level starvation is handled separately: see section 18.)
- `RETURNING` order is not guaranteed. Callers must not rely on it.
- Under heavy contention, workers can briefly see fewer than `LIMIT` rows because the rest are locked by peers. That is expected, and the next poll picks up the remainder.

**Heartbeat (extend lease)**

```sql
UPDATE jobs SET locked_until = now() + make_interval(secs => $4), updated_at = now()
WHERE id = $1 AND status = 'running' AND locked_by = $2 AND attempts = $3;
```

0 rows affected means the lease is lost, so the worker cancels the handler's context. Heartbeat interval is lease/3, so two missed beats are tolerated.

**Complete / fail** are fenced the same way (`WHERE id AND status='running' AND locked_by AND attempts`), and the failure variant computes the next `status` and `run_at`:

```sql
UPDATE jobs SET status = $4, run_at = $5, last_error = $6, finished_at = $7,
       locked_by = NULL, locked_until = NULL, updated_at = now()
WHERE id = $1 AND status = 'running' AND locked_by = $2 AND attempts = $3;
```

**Reaper (lease recovery).** Every worker runs a reaper loop. `SKIP LOCKED` makes concurrent reapers safe, so no leader is needed.

```sql
WITH expired AS (
    SELECT id FROM jobs
    WHERE status = 'running' AND locked_until < now()
    ORDER BY locked_until
    LIMIT $1
    FOR UPDATE SKIP LOCKED
)
UPDATE jobs j
SET status       = CASE WHEN j.attempts >= j.max_attempts THEN 'dead' ELSE 'retrying' END,
    run_at       = now(),
    finished_at  = CASE WHEN j.attempts >= j.max_attempts THEN now() END,
    last_error   = 'lease expired (worker crashed or stalled)',
    locked_by = NULL, locked_until = NULL, updated_at = now()
FROM expired WHERE j.id = expired.id;
```

I chose a **separate reaper** rather than adding `OR (status='running' AND locked_until < now())` to the claim query. The OR forces a worse plan (no single index serves both branches) and slows the hottest query. The cost is up to one reaper interval of extra recovery delay.

## 6. Retries and backoff

`delay = min(cap, base * 2^(attempts-1))`, then **equal jitter**: `delay/2 + rand(0, delay/2)`. Defaults: base 5s, cap 1h, `max_attempts` 5.
- Jitter prevents synchronized retry storms after an outage (thundering herd).
- Equal jitter, not full jitter, keeps a floor on the delay so a retry cannot fire near-instantly.
- Randomness is injected (`func() float64`) so backoff is testable deterministically.
- Handlers signal a permanent error with a sentinel (`worker.Permanent(err)`), which sends the job to `failed` with no retries.

## 7. Scheduling (Phase 4 preview)

- **Delayed jobs:** `run_at` in the future. No extra machinery.
- **Cron:** a `schedules` table (`cron_expr`, `timezone`, `misfire_policy`, `next_fire_at`, job template). The scheduler transaction locks due schedules with `FOR UPDATE SKIP LOCKED`, inserts a job, and advances `next_fire_at`, all atomically.
- **Misfire policies:** `fire_once` (catch up with one run), `skip` (jump to the next future slot), `fire_all` (backfill every missed slot, bounded).
- **Never double-fires, defence in depth:**
  1. *Leader election* via `pg_try_advisory_lock`. It is session-scoped, so it needs a dedicated connection outside the pool, and it is not compatible with transaction-mode PgBouncer. The lock releases automatically if the connection dies.
  2. *Idempotent fire key.* The job's `idempotency_key` is `schedule_id:fire_time`. If two schedulers ever overlap (a split brain), the unique constraint rejects the second insert. This is the stronger guarantee. The lock is an efficiency optimisation.
- Cron parsing uses `robfig/cron/v3` (parser only). Writing a correct cron and DST-aware parser by hand is a bug farm.

## 8. API and auth

| Endpoint | Purpose |
|---|---|
| `POST /jobs` | Submit. `201` on create. `200` with the existing job if `idempotency_key` already exists for the tenant. |
| `GET /jobs/{id}` | Fetch status. Returns `404` (not `403`) for another tenant's job, so existence does not leak. |
| `POST /jobs/{id}/replay` | Replay a `dead` or `failed` job (Phase 3). |
| `GET /healthz` | Liveness: process is up. Never touches the DB. |
| `GET /readyz` | Readiness: DB ping succeeds. |

Auth: `Authorization: Bearer <api-key>`. The key is hashed and looked up in `api_keys`, which yields `tenant_id`. The tenant always comes from the key, never from the request body.

## 9. Retention

Finished rows stay queryable for `RETENTION` (default 7 days). A batched reaper deletes them:

```sql
DELETE FROM jobs WHERE id IN (
    SELECT id FROM jobs
    WHERE status IN ('succeeded','failed','dead') AND finished_at < now() - $1::interval
    LIMIT 1000 FOR UPDATE SKIP LOCKED);
```

Small batches keep locks and WAL bursts short. **Side effect:** deleting a row frees its idempotency key, so the dedup window equals the retention period. Documented in the API contract. Time partitioning is a Phase 8 talking point, because it complicates `UNIQUE`, `SKIP LOCKED`, and cron.

## 10. Graceful shutdown (Phase 3)

On SIGTERM: stop claiming, let in-flight jobs finish up to `SHUTDOWN_GRACE`, then cancel the stragglers' contexts and release their leases back to `pending` with `attempts - 1`, because being killed by a deploy is not the job's fault. The Kubernetes `terminationGracePeriodSeconds` must be at least the max job timeout plus a buffer (Phase 6).

## 11. Failure modes

| Failure | Behaviour | Mechanism |
|---|---|---|
| Worker crashes mid-job | Job re-runs after the lease expires (about lease + reaper interval). | Reaper. Attempt was already counted. |
| Worker partitioned or paused, handler still running | The job may run twice. Only the new owner's result is recorded. | Fencing on `attempts`. Handlers must be idempotent. |
| Handler hangs | Per-job timeout cancels its context. Heartbeat is stopped, so the lease also expires. | `context.WithTimeout`, lease. |
| Poison-pill job that kills the process | Stops after `max_attempts`, then `dead`. | `attempts` incremented at claim. |
| Postgres unavailable | API returns 503. Workers back off and retry. Running handlers continue, but their completion writes retry until the lease is lost. | Retry with backoff in the store layer. |
| Postgres failover | In-flight claims are lost with their transactions, which is safe. Committed state is preserved if synchronous replication is used. | Postgres HA, which is out of scope here and noted. |
| Scheduler leader dies | The standby acquires the advisory lock, and no schedule is lost. | Advisory lock auto-release, `next_fire_at` is persisted. |
| Two schedulers overlap | The second insert is rejected. | Unique idempotency key. |
| Thundering herd after an outage | Retries are spread out. | Jitter. |
| Clock skew between machines | No effect. | DB clock is the only time source. |
| Duplicate submit (client retry) | Same job returned. | `(tenant_id, idempotency_key)` unique. |

## 12. Scaling limits and what breaks first

1. **Dead tuples and vacuum.** Each job produces roughly 3 row versions (insert, claim, complete). `status` is in an index predicate, so these updates are not HOT. This is the first thing to degrade under sustained load. Mitigations: aggressive per-table autovacuum settings, lower `fillfactor`, short retention, and batched deletes.
2. **Claim contention.** `SKIP LOCKED` removes blocking, but all workers hit the same index head. Batch claiming amortises round trips. Sharding by queue or tenant is the next step.
3. **Poll latency vs DB load.** Pickup latency is bounded by the poll interval. Use jittered polling with backoff when idle. `LISTEN/NOTIFY` is an optional later optimisation, with notifications as a hint only and polling as the source of truth.
4. **Single primary write throughput.** The realistic ceiling is on the order of thousands of jobs/sec on modest hardware. The Phase 7 benchmark will measure the actual number, and no number is claimed before then.

## 13. Dependencies (justified)

| Dependency | Why | Phase |
|---|---|---|
| `jackc/pgx/v5` (+ `pgxpool`, `stdlib`) | Postgres driver: native types, pooling, context support. `stdlib` only feeds golang-migrate. | 1 |
| `golang-migrate/migrate/v4` | Requested. Versioned up/down migrations, embedded with `iofs`. | 1 |
| `testcontainers-go` (+ postgres module) | Real-Postgres integration tests when Docker is available. `SKIP LOCKED` semantics cannot be faked. | 1 |
| `robfig/cron/v3` | Cron expression parsing only (the schedule maths and misfire logic are ours). | 4 |
| `prometheus/client_golang` | Metrics. | 5 |
| `go.opentelemetry.io/otel` (+ `sdk`, `otlptracehttp`) | Tracing. The SDK and exporter are only started when an OTLP endpoint is configured. | 5 |
| `gopkg.in/yaml.v3` | Test only: parses rendered Helm manifests in `test/helm`. | 6 |

The webhook outbox (section 23) adds **no dependency**: signing is `crypto/hmac`, the SSRF guard is `net/netip` plus a `net.Dialer` control hook, and delivery is `net/http`.

The Tenant operator (section 24) is a separate Go module (`operator/go.mod`) with its own dependencies, so the services' module and binaries do not gain them: `sigs.k8s.io/controller-runtime` and `k8s.io/{api,apimachinery,client-go}` (the controller machinery), `sigs.k8s.io/controller-tools` as a build-time `go tool` (code and CRD generation), and `go-logr/logr` (the `slog` bridge). The relay's ack batching (section 23) also adds none.

Deliberately **not** used: a web framework (Go 1.22+ `ServeMux` handles method and path patterns), a logging library (`log/slog`), an assertion library (stdlib `testing` plus table-driven tests), a CLI framework (`flag` with subcommands for `jobctl`), and a uuid library (Postgres generates ids).

## 14. Package layout and interfaces

```
cmd/{api,worker,scheduler,jobctl}   thin main(): config, wiring, signal handling
internal/job        domain types: Job, Status, transitions (pure, no I/O)
internal/queue      Store interface + Postgres impl: Enqueue, Claim, Heartbeat, Complete, Fail, Reap
internal/worker     poll loop, handler registry, heartbeat, backoff, shutdown
internal/scheduler  cron, leader election, misfire policy
internal/outbox     webhook endpoints, the delivery relay, signing, SSRF guard (section 23)
internal/api        HTTP handlers, auth middleware
internal/metrics    Prometheus collectors
internal/config     env-based config, validated at startup
```

Interfaces are small and defined by the consumer, for example `worker` depends on a 4-method `Claimer` interface and not on the whole `Store`, so worker logic is unit-testable with a fake. No package-level state. The `Clock` and the jitter source are injected.

## 15. Testing strategy

- **Unit:** state-transition table (valid and invalid edges), backoff math with an injected RNG, handler registry, cron next-fire and misfire logic with an injected clock.
- **Integration (testcontainers):** claim exclusivity, fencing, lease expiry and reclaim, idempotent submit, auth and tenant isolation.
- **Correctness at scale (Phase 2):** 50 workers, 100k jobs. Each handler records its job id in a table with a unique constraint on `(job_id, attempt)`. Assert `count = 100000`, zero lost, and zero duplicates when no failures are injected.
- **Chaos (Phase 7):** kill workers and pods mid-run, then assert all jobs reach a terminal state.
- Always run with `-race`.

## 16. Decisions taken (formerly open questions)

1. `failed` (permanent error, never retried) vs `dead` (retries exhausted): kept as designed. Both are terminal and replayable. Unknown job types are `failed`.
2. `idempotency_key` is unique **per tenant**.
3. Added `type`, `tenant_id`, `finished_at`, `timeout_seconds`, `traceparent` and an `api_keys` table beyond the original column list.
4. One queue per claim call; a worker with several queues polls them in order (strict queue priority). Strict priority within a queue can starve low-priority work.
5. `attempts` is counted at claim time, so a crash consumes an attempt.
6. Go version: the module started at `go 1.23` and was **raised to 1.26** after Trivy found CRITICAL/HIGH vulnerabilities in the old pinned dependencies (section 17). Docker was initially unavailable; once installed, the container paths were verified (section 17).

## 17. Implementation notes: where the build departed from the plan

**Decisions made while building**

- **Stricter lease constraint.** The planned `(status = 'running') = (locked_by IS NOT NULL AND locked_until IS NOT NULL)` also accepted a non-running row with only one lease column set. The built constraint requires both set when running and both null otherwise. A test confirms the database rejects a `running` row with no lease.
- **Relative delays are resolved on the database clock.** `delay_seconds` is sent as an interval and added to `now()` in SQL, not computed from the API server's clock. Only an explicit absolute `run_at` uses the client's clock, which is inherent.
- **Pickup latency is measured in the claim statement** (`now() - run_at` in `RETURNING`), so the SLO metric is immune to clock skew.
- **The claim call is not cancelled by SIGTERM.** The server may have committed the claim already; cancelling the client side would strand those jobs until their leases expire. The poll loop checks the context *before* claiming and lets an in-progress claim finish.
- **Finalising writes run on a detached context** with a timeout and a few retries, so a cancelled or timed-out handler can still record its outcome. If the write ultimately fails, lease expiry recovers the job (at-least-once preserved).
- **Forced shutdown releases, it does not fail.** A job interrupted by a deploy is returned to `pending` with its attempt refunded.
- **Reaper and retention sweeper run inside every worker**, made safe by `SKIP LOCKED`; no singleton or leader is needed.
- **Queue-depth metrics are exported by the scheduler leader only**, with a short cache and zero-filled series for every known queue, so there is exactly one series per queue and "absent" never means "healthy".
- **Trace context travels in the job row** (`traceparent`), which lets one trace span the API, the database, and a separate worker process. Cron fires start their own root span and store its context.
- **API keys are SHA-256 hashed** (they are 256-bit random, so a slow hash adds latency without adding security).

**Findings from testing that changed the design or its documentation**

- **Killed-session failover overlaps briefly.** When a leader's database session is terminated, Postgres releases the advisory lock immediately, a standby acquires it, and the old leader only notices on its next check (at most one check interval, 1s). For up to that window two replicas believe they lead. This is exactly why double-fire safety does **not** rest on the election: row locks plus the per-slot idempotency key hold regardless. `TestNeverDoubleFiresWithoutLeaderElection` runs six schedulers with election disabled and still gets exactly one job per slot, and the election test asserts overlap resolves to a single leader rather than pretending it never happens. A graceful leader stop never overlaps.
- **In-process chaos found no violations, and counts what it should.** With 12 of 20 workers killed at random, the test asserts a job can only have executed more times than once if it was claimed more than once (`attempts`), which is the at-least-once contract stated precisely.
- **Benchmarks showed commit rate, not CPU, is the limit** (see OPERATIONS.md, "What breaks first"), which is why completion batching was the first optimisation built (section 19).

**Verification, and what running it for real found**

Once Docker, the validation tools and a kind cluster were available, everything except the GitHub Actions runtime and a managed cloud cluster was run: the 220-test suite through testcontainers (0 skipped), the four images (BuildKit, non-root, Trivy), the full Compose stack, a smoke test, graceful `docker stop`, container chaos, k6 against the containers, `golangci-lint`, `helm lint`, `kubeconform`, `promtool` rule tests, `amtool`, `hadolint`, `actionlint`.

That run found real defects, none visible before. They are worth listing because they are the argument for running things:

| Found by | Defect | Fix |
|---|---|---|
| Trivy on the first image | Images were built with end-of-life Go 1.23, shipping its unpatched standard library | Build images with the current Go toolchain |
| Trivy, second pass | Pinning dependencies to keep `go 1.23` left **2 CRITICAL** (pgx) and ~26 HIGH CVEs in the binaries (x/crypto, x/net, otel sdk, grpc, ...) | Upgraded; `go.mod` is now `go 1.26`. Dependencies are kept patched, not pinned old |
| First container test run | The testcontainers path was broken (my command override collided with the module's default), **and every DB test silently skipped and reported `ok`**, so a broken database setup would have been a green build | Fixed the command; a missing database now fails the run when one is required (`REQUIRE_TEST_DB=1`, set by `make test` and CI) |
| First `make up` | Compose published Postgres on 5432, which clashes with the local Postgres most developers run | Loopback-only, configurable ports, Postgres on 55432 |
| k6 on the containers | The API's connection pool (default 10) throttled the write path. A controlled experiment later showed the condition: identical on an idle database, but p95 **1,637 ms vs 146 ms** (10 vs 40 connections) while workers hammer the database with commits | Pools sized per component (API 40, worker 20, scheduler 5) |
| A Grafana screenshot of a chaos run | **The "jobs reclaimed from expired leases" panel was flat zero** while worker logs reported reclaimed jobs: counters were created at their first increment, which `rate()`/`increase()` cannot see, so the first crash recovery on each worker was invisible and `WorkerCrashesDetected` would have missed it | Fixed-label counters created at zero on startup; regression test (mutation-tested) and a promtool test |
| Charting the chaos run's Prometheus series | They contradicted the database (throughput "collapsing" while 5,000 jobs completed): containers killed every few seconds live shorter than one scrape interval, and the rate window averaged in the previous experiment | The chaos chart is drawn from the database; worker metrics come from a kill-free burst experiment; app targets scraped every 5 s |
| Charting the burst | The pickup-latency quantiles plateaued at "p99 60 s" for a 47 s burst: the top finite histogram buckets are 30, 60 and 300 s and `histogram_quantile` interpolates inside one | Replaced that panel with per-worker claim rates; the limit is documented |
| A Grafana dashboard review | The scheduler-leadership panel listed worker pods (every binary registers the same gauge) | The panel filters `job="scheduler"` |
| Chaos on containers | `docker kill` is a manual stop, so Docker does not restart it under `restart: unless-stopped` (a real crash is restarted) | The harness plays the orchestrator and restarts what it kills |
| Tooling checks | `make k8s-validate` and the CI step **validated zero resources and passed** when `helm template` failed (pipe without `pipefail`) | `pipefail`, plus a guard that fails if nothing was validated |
| Tag check | `aquasecurity/trivy-action@0.28.0` does not exist (the scan job would have failed on first use); `golangci-lint-action@v6` only supports linter v1 | Corrected tags; moved to golangci-lint v2 |
| Rate-limit tests | Timing assumptions held only on a fast machine | Assertions use the elapsed time actually measured |

**Kubernetes and GitOps** (kind, KEDA, metrics-server, Argo CD) found a second wave:

| Found by | Defect | Fix |
|---|---|---|
| First `helm install --wait` | **Deadlock in demo mode:** the post-install migration hook only runs after `--wait` succeeds, but KEDA's ScaledObject cannot be Ready until the table exists | Demo mode uses a plain per-revision Job; real databases keep the pre-install hook |
| Same install | KEDA runs in another namespace and could not resolve the short demo database host | Namespace-qualified host in the demo `DATABASE_URL` |
| KEDA warnings | `cooldownPeriod` is ignored when `minReplicaCount > 0`; my chart set it anyway | Rendered only for scale-to-zero; documented |
| Changing the secret | KEDA caches the resolved secret and does not notice rotation | Documented (restart the operator or touch the ScaledObject) |
| Enabling NetworkPolicy, then restarting pods | **Default-deny blocked new connections to the demo Postgres**; the app looked healthy only because old pods kept old connections | Added the missing ingress allow (app and KEDA); the verification suite now restarts every pod before judging |
| Chaos with `kubectl delete --force` | It is not a crash (SIGTERM plus a 2 s grace absorbed every job), so the test proved nothing | Kill containers immediately with `crictl stop -t 0` |
| 100-second jobs on a 60 s grace | My test jobs hit the 60 s default timeout and failed legitimately | Per-job timeout above the grace; documented that such jobs restart on every deploy |
| First run of the committed verify script | `wait_for ... test "$(cmd)" = x` evaluates `$(cmd)` once, so it polled a frozen value; and cron `noop` jobs broke a job count | `wait_eq` re-runs the command each poll; counts filter by type |
| Argo CD | A busybox "dumb HTTP" git server is unreadable by Argo's git library | Test repo is served with `git daemon` |

**The first real GitHub Actions run** (after pushing) passed `test`, `lint`, `chart`, `smoke` and the whole Kubernetes workflow, and found three more things:

| Found by | Defect | Fix |
|---|---|---|
| The `images` jobs | **The Trivy gate was misconfigured.** `trivy-action` ignores `severity` for `format: sarif` unless `limit-severities-for-sarif` is set, so four `UNKNOWN`-severity Debian LTS advisories (`tzdata` x3, `ca-certificates`, all with fixes already published, in the distroless base) failed a gate meant for fixable HIGH/CRITICAL findings. The findings were also invisible: SARIF output goes to a file, not the log | Two steps: a non-failing report of every severity to code scanning, and a gate (`format: table`, HIGH/CRITICAL, ignore-unfixed) that prints what it finds |
| The repository's first minutes | The `dependabot.yml` I wrote opened **ten pull requests at once**, each starting the full pipeline and queueing the real run behind them | Grouped updates, weekly, capped open PRs |
| Reading the CI log | The Trivy local scan I had run was clean only because my local vulnerability database cache was stale (and could not be deleted: root-owned) | Always scan with a fresh cache directory; the fresh scan reproduced CI's four findings exactly |

Verified on the cluster: KEDA scaling up (2 -> 4 -> 8) and down (8 -> 6 -> 4 -> 2); crash recovery (0 lost, cron exact); rolling deploys that drain in-flight jobs; forced release of jobs longer than the grace (attempt refunded); node drains that respect PodDisruptionBudgets; NetworkPolicy blocking and allowing; Argo CD deploying the chart, healing drift, rolling out a commit and rolling back on `git revert`.

After the fix the `images` jobs passed, pushed four public images to GHCR, and `promote` committed the new tag to `values-prod.yaml`; the published images were pulled, run and re-scanned. The published images were later rolled out through Argo CD on kind (`PUBLISHED=1 make argocd-verify`; the registry and sha tag come from `origin/main`, and the script asserts that every app container runs a `ghcr.io/...:sha-...` image pulled by digest, so a silent fall back to local images fails). Still unverified: a managed cloud cluster, real ingress controller, external database and secret manager; Argo CD reading the real GitHub repo over HTTPS (the check serves a throwaway git repo inside the cluster); an image-tag change as the rolled-out commit (it rolled out a value change). (The API HPA scaling out under load was verified later with `make hpa-verify`: 2 -> 4 replicas, load spread across all four pods. A first attempt through `kubectl port-forward` looked like a failure of balancing, one pod at 1117m and three at 1m, but port-forward pins every connection to one pod; the script therefore generates load inside the cluster through the Service.)

## 19. Completion batching (group commit)

**Problem.** Benchmarks showed every job costs one durable commit when it completes, and one Postgres commits for the whole fleet. Past a few workers, extra containers added contention rather than throughput (peak at 4 workers, then a fall).

**Design.** `Store.CompleteBatch(refs)` completes many jobs in one statement:

```sql
UPDATE jobs j SET status = 'succeeded', locked_by = NULL, locked_until = NULL, finished_at = now(), updated_at = now()
FROM unnest($1::uuid[], $2::text[], $3::int[]) AS r(id, worker, attempts)
WHERE j.id = r.id AND j.status = 'running' AND j.locked_by = r.worker AND j.attempts = r.attempts
RETURNING j.id
```

The fence is the same as `Complete`, applied **per row**. A row that does not match is simply not updated; the store returns which refs were completed, and the worker turns each missing one into `ErrLeaseLost` for that job alone. The statement is atomic, so a statement-level error means nothing committed and every waiter retries through the existing `write()` loop.

In the worker, each finishing job sends its ref to a `completer` and **blocks until its batch is committed**. One flusher goroutine writes whatever has accumulated, then immediately whatever piled up while that write was in flight. This is group commit: no timer, so no added latency when idle, and a batch size that adapts to the commit latency under load. Because the job goroutine blocks, its execution slot and lease are held until the result is durable, so concurrency limits, graceful shutdown and the reaper behave exactly as before. After `Run` has drained, the completer is stopped (flushing what is waiting); a handler that finishes after that falls back to a direct write rather than blocking forever.

**What I tried first, and why it changed.** The first version held results for a fixed 5 ms window. It cut commits per job from about 1.0 to 0.25 but was *slower* at 1 and 2 workers, because every job kept its slot for the extra wait. Group commit has the same commit reduction without that cost, so the timer survives only as an optional `linger`, documented as not worth setting. A variant with three concurrent flushers was no better than one, so it was removed.

**Measured.** At 8 workers: 3,997 to 6,054 jobs/s (+51%), commits per job 0.84 to 0.24. At 1 to 4 workers there is no difference beyond run-to-run noise. Throughput rose less than commits fell, so commit rate was a limit but not the only one (see OPERATIONS.md, "Completion batching").

**Tradeoffs.** A success is recorded up to one write later, so a crash in that window re-runs the job: within at-least-once, and bounded by one statement. It is opt-in (`WORKER_COMPLETE_BATCH`) because it is neutral at small scale. Only successes are batched: failures and releases are rare and carry per-job parameters.

**Proof.** `CompleteBatch` is tested per row (mixed batch with wrong-owner and wrong-attempt rows; replaying a batch completes nothing; a zombie cannot complete through the batch path). **Mutation check:** removing `AND j.attempts = r.attempts` made `TestCompleteBatchIsFencedPerRow` fail. The 50-worker, 100,000-job test passes with batching on (0 duplicates, 0 lost), as does container chaos (8 SIGKILLs, 12,000 of 12,000 succeeded, 101 recovered, 0 cron duplicates or gaps) and a graceful stop mid-job.

## 20. The cached plan trap (found by investigating uneven burst claims)

**Symptom.** In the first burst chart, two workers claimed far more than the other two for about 30 s, while the total looked right. I first called it "not a metrics artifact, cause unknown". That was wrong on both counts.

**Method.** Stop trusting the metric under investigation. Each worker logs a line per finished job with a timestamp, so counting log lines per worker per second gives ground truth that does not go through Prometheus. Then reproduce the original conditions (two long-running workers, two scaled out), then change one variable at a time.

**Finding 1: a metrics artifact.** With ground truth even (15,221 / 14,986 / 14,871 / 14,922 jobs, equal per-second rates from the second second), Prometheus still showed the least busy worker at 41 to 60% of the busiest for about 14 s. A 20 s `rate()` window needs 20 s to fill, and `jobs_claimed_total` was created lazily, so a worker that had never claimed anything had no series until its first claim and everything before the first scrape was invisible. Same root cause as the reaped-counter bug. Fix: `workerObserver.Prime` creates the claim and pickup series per queue, and the `succeeded` duration series per queue and type, at startup (`worker.New` calls it through an optional `Primer` interface). Not every outcome is primed, because that would multiply the duration histogram's series by six per type.

**Finding 2: a real slowdown, and the original imbalance with it.** Some bursts were genuinely slow, and in those runs the per-worker totals really were unequal (up to 12,967 to 18,154 jobs). The discriminating observation was CPU: during the slow phase **Postgres was at about 400% while the workers were at 2 to 3%**, with only four active backends (one per worker) and no lock or WAL waits. The workers were waiting for four claim queries that each burned a core.

**Cause.** `pgx` prepares each statement per connection. After five executions Postgres may switch a prepared statement to a generic plan and cache it. A fresh worker polls the empty table every second, so it adopts a generic plan made from empty-table statistics. For the claim statement, `UPDATE ... FROM picked` is then planned as a hash join against a **sequential scan of all of `jobs`** (16.7 ms, versus 0.2 ms for the index plan, measured by forcing a generic plan by hand). The plan stays cached until something invalidates it, in practice autovacuum's next analyze of the table, up to about a minute later. That is why the slow phase lasts 30 to 55 s, ends abruptly, and does not happen every time. Long-lived workers had adopted their plan when the table was large and never hit it.

**What was ruled out.** Connection setup (all 84 connections existed by t=6 s; Postgres limit 200). Checkpoints (several fast runs overlapped a checkpoint and the slowest run did not). A rebuild of the images beforehand (a burst straight after a no-cache build was fast). Stale statistics alone (the claim plan is an index scan, 0.2 to 0.35 ms, with or without `ANALYZE`). And disabling autovacuum with a manual `ANALYZE` at t=24 s did not reproduce the slowdown, because those workers were long-lived: the trap needs a freshly adopted plan, not just missing statistics.

**Causal test.** The same cold burst, 3 runs each, alternating: with `plan_cache_mode=force_custom_plan` on the workers' connections 26, 31, 31 s; with the default 65, 80, 83 s. After the code fix: 31, 38, 34 s. `scripts/perf-cold-burst.sh` reproduces it side by side (an explicit `plan_cache_mode=auto` in the DSN restores the old behaviour): median 61 s before, 29 s after, 4 runs each.

**Fix.** `queue.Connect` sets `plan_cache_mode=force_custom_plan` on every pooled connection unless the connection string already chooses one. Alternatives considered: `QueryExecModeExec` for the claim only (more surgical, but leaves other stats-sensitive statements such as the reaper exposed, and changes parameter encoding); rewriting the claim as a `ctid`-based update (always a TID scan, but couples the core query to a physical detail); `MinConns` (irrelevant, connections were not the problem). **Cost:** planning on every execution. Not visible at the measured scale (fixed runs match the warm baseline); worth rechecking if statements become complex.

**What is not proven.** The slow runs did not capture the cached plan itself (that would need `auto_explain` in the target database), so the chain "cached generic plan, hash join, seq scan" rests on the CPU profile, the hand-forced plan and the on/off experiment, not on a photograph of the bad plan. One pre-fix run was fast (21 s), consistent with an intermittent trap but not proof of it.

**Lesson.** A benchmark number that varies by 3x between identical runs is a finding, not noise. Two things were hiding each other: a metric that exaggerated the effect and a real effect that the metric made look like a metric problem.


## 21. Wake-up notifications (LISTEN/NOTIFY)

**Problem.** An idle worker finds new work only by polling, so a job submitted to an idle fleet waits up to one poll interval (1 s by default; a mean of about half of that) before anyone looks. Polling also costs a query per worker per interval even when nothing is queued. Shortening the interval trades the first problem for the second.

**Decision.** Workers `LISTEN` on a Postgres channel; the API and the scheduler send a notification when a job becomes runnable. A notification **is only a hint that ends an idle sleep early**. The worker then runs exactly the same claim query (`FOR UPDATE SKIP LOCKED`), so a notification changes *when* a worker looks and never *what it may claim*. Nothing about correctness depends on a notification arriving, which is the property that makes this safe to add to a queue whose guarantee is at-least-once.

**Mechanism** (`internal/queue/notify.go`).

- **Producer: `Notifier`, coalesced.** `NOTIFY` takes a lock at commit that serializes every transaction that sent one, so a notification per inserted job (or a trigger on `jobs`) would put a single-file queue in front of the commits that already limit write throughput. Instead `Enqueue`, `Replay` and a cron fire call `Notifier.Notify(queue)` *after* their commit, and the notifier sends at most one `pg_notify` per queue per window (25 ms) from its own statement: the first job after a quiet period notifies at once (leading edge), jobs that arrive while the window is open share one notification sent when it closes (trailing edge). Sending is asynchronous and best effort, so it can neither delay nor fail an enqueue.
- **Consumer: `Listener`.** One dedicated connection per worker (not from the pool: `LISTEN` is session state), filtered to the worker's queues. It signals a capacity-1 channel, so a burst of hints is one wake-up. On connection loss it reports unhealthy, reconnects with backoff, and signals once after reconnecting, because hints sent while it was away are gone. TCP keepalives (10 s idle, 5 s interval, 3 probes) turn a silently dropped connection into an error in about 25 s instead of the OS default of hours. **Self-test before it reports healthy:** after `LISTEN`, a second short-lived connection sends a unique probe and the listener waits (3 s) for it to arrive; only then is `Healthy()` true. See "The pooler trap" below.
- **Worker.** The idle wait is a select on the timer, the wake channel and shutdown. While the listener is healthy the timer is `FallbackPoll` (the poll is then only a safety net); while it is down, or after a failed claim, it is the normal `PollInterval`. `FallbackPoll` defaults to `PollInterval`, so enabling notifications never makes any pickup slower.

**What is not announced.** Only a job that is runnable *now* notifies. A delayed job, a future `run_at` and a retry with backoff become runnable at a future time and nothing announces that moment; they are found by the poll. The obvious alternative, asking the database for the earliest `run_at` and sleeping until then, is not cheap here: the claim index is `(queue, priority DESC, run_at, id)`, so `min(run_at)` is one index probe per priority. The consequence is a real tradeoff that is exposed rather than hidden: raising `FallbackPoll` cuts idle queries but lets retried and scheduled jobs wait up to that long past their time.

**Failure model.**

| What goes wrong | What happens |
|---|---|
| A notification is lost (nobody was listening, the process died between commit and notify, the send failed) | The job is found by the next poll. `notifications_sent_total{result="error"}` counts failed sends |
| The `LISTEN` connection drops | `worker_notify_listener_up` goes to 0, the worker polls at `PollInterval`, the listener reconnects and signals once |
| The listener cannot connect at all | The worker never leaves normal polling |
| Many workers wake for one job | One wins `SKIP LOCKED`; the rest find nothing and go back to sleep (`worker_wakeups_total{outcome="empty"}`) |
| The connection goes through a **transaction-mode pooler** (PgBouncer) | `LISTEN` succeeds but notifications are never delivered. The probe does not arrive, the listener **never reports healthy**, retries with backoff and logs why, and the worker keeps polling at `PollInterval` (the long `FallbackPoll` is not applied). Correctness was never affected |

**Measured** (`scripts/perf-notify.sh`, `scripts/perf-notify-retry.sh`; Compose on one shared WSL2 machine, so the shape is reliable and the absolute numbers are not; chart: [perf-notify-wakeups.png](images/perf-notify-wakeups.png)). Pickup latency is the worker's own `pickup_ms` log field (database clock: claim time minus `run_at`), one value per job, for 40 jobs submitted at random phases to an idle fleet with the default 1 s poll:

| Workers | Mode | p50 | p95 | max |
|---|---|---|---|---|
| 2 | poll | 377 ms | 635 ms | 658 ms |
| 2 | notify | **9 ms** | 11 ms | 12 ms |
| 2 | notify + 10 s fallback | 9 ms | 12 ms | 16 ms |
| 8 | poll | 69 ms | 273 ms | 444 ms |
| 8 | notify | **7 ms** | 9 ms | 32 ms |
| 8 | notify + 10 s fallback | 7 ms | 29 ms | 40 ms |

- **The win shrinks as the fleet grows.** With 8 workers polling on independent timers, someone is usually about to look anyway, so polling's median is 69 ms, not 377. Notifications help most for small fleets and for the tail (p95 273 ms to 9 ms). Do not quote the 2-worker figure as "the" improvement.
- **Notifications do not reduce idle queries by themselves.** Empty claim polls per second were 1.9 / 2.0 / 0.2 (2 workers: poll / notify / notify with a 10 s fallback) and 8.0 / 8.0 / 0.8 (8 workers). The reduction comes only from raising `FallbackPoll`, and it is paid for below.
- **The herd is real but cheap.** At 8 workers, 41 wake-ups found a job and 288 found nothing: about 7 of 8 woken workers lose the race, as expected, each costing one cheap indexed query.
- **Submit throughput: no detectable difference, not proof of zero.** Over 8 alternating pairs of 20,000 submits, median 1,548 req/s without and 1,500 with notifications, p99 113 ms vs 114 ms. The paired per-run differences ranged from -21% to +37% with no consistent sign (the first four pairs favoured notify, the last four poll: machine drift), so a regression of a few percent could hide inside this noise. A first 3-pair run was inconclusive in the same way, which is why it was repeated.
- **The cost of a long fallback is real.** Retried jobs are not announced. With 12 retried jobs per mode, the second attempt started late (past its `run_at`) by a median of 320 ms with polling, 649 ms with notify and a 1 s poll (n=12, the median difference is sampling noise: both are uniform on 0 to 1 s), and 478 ms with a 10 s fallback, **but up to 8.9 s late, and 3 of 12 were more than 7 s late.** Other jobs' notifications wake workers that then also claim due retries, which is why the median looks fine; a retry that lands in a quiet period waits for the fallback poll.


**Tradeoffs.** One extra database connection per worker (budget it: total connections gain `+1 per worker`). Up to `workers` wake-ups per notification, of which one is productive, so idle query volume does not fall unless `FallbackPoll` is raised. The hint carries only the queue name, so a worker serving several queues re-checks them in priority order as usual. It is opt-in (`NOTIFY` on the API and scheduler, `WORKER_NOTIFY` on workers; the Helm chart's `notify.enabled` sets all three) because it adds a connection and only matters when pickup latency matters; roll workers out first, since a listener with no publisher is harmless, then the publishers.

**Verified on the real stack with notifications on** (Compose, `NOTIFY=true`): `make smoke` passes, and `make chaos-docker` (11 SIGKILLs of workers and schedulers, whose `LISTEN` connections die with them) ended with 4,000 of 4,000 jobs succeeded, 0 lost, 0 cron duplicates, 0 gaps (59 jobs recovered after a crash), and every restarted worker was listening again afterwards.

**The pooler trap (measured against a real PgBouncer, and a first fix that was wrong).** With PgBouncer 1.x in `pool_mode=transaction` in front of Postgres 16, the listener's `LISTEN` succeeded, `Healthy()` was true, and a hint sent by another client was **not delivered within 3 s**; in `session` mode it was delivered. The pooler hands the server connection to other clients after every statement, so an idle listener is not attached to the connection that carries its notifications. My first fix sent the self-probe *through the listening connection*, and it **passed behind the transaction-mode pooler** (healthy again, still deaf): while that client's own statement is in flight it is attached to the server connection, so the pooler forwards the notification it caused, whereas a hint from another client arrives while it is idle and is dropped. The probe therefore has to come from a second connection, which is what is shipped; behind the same PgBouncer it now leaves the listener unhealthy (checked for 8 s), and in session mode it is healthy in about 250 ms. Cost: one extra short-lived connection per (re)connect, so a fleet that starts together briefly needs about one more connection per worker.

The regression test cannot start PgBouncer in CI, so `notify_pooler_internal_test.go` runs the listener through a small TCP proxy that models this: a notification is forwarded only while a client request is in flight and dropped otherwise. It was mutation-checked in both directions: with the probe removed, and with the probe sent through the listening connection (the wrong design), the test fails. A transparent-proxy control test shows the same listener becomes healthy and receives hints, so the test cannot pass merely because the proxy is broken.

**Verified through a real primary failover** (`make failover-verify`, `scripts/failover-verify.sh`, `test/failover`). A Postgres 16 primary and a streaming-replica standby run in Docker. The real `Notifier`, two `Listener`s and two workers run against a TCP proxy that stands in for the virtual IP or DNS name that moves in production, and submit one job every 100 ms for 45 s (workers have a deliberately long 30 s fallback poll, so only a hint or a reconnect catch-up can explain a fast pickup). After 8 s the script SIGKILLs the primary, 2 s later promotes the standby (`pg_ctl promote`), then repoints the proxy. Over three consecutive runs:

| | result |
|---|---|
| Submit outage (first error to first success) | 3.4 to 3.6 s (about 35 submits failed) |
| Jobs acknowledged but absent on the new primary | 0 of about 380, in every run |
| Acknowledged jobs that reached `succeeded` | all of them, none stuck |
| Both listeners | went unhealthy at the kill, healthy again 3.4 to 3.7 s after the proxy was repointed |
| Pickup latency of jobs submitted 8 s or more after recovery | p50 8 to 9 ms, max 17 to 40 ms (the 30 s poll is not what picks them up) |
| Duplicate runs | one job ran twice in one run (it was in flight at the kill; at-least-once, as designed) |

The check is mutation-tested: with the notifier not wired in (`-no-notify`), pickup after recovery falls to a p50 of 9 to 14 s and exactly that check fails. A first version of the driver read "all listeners healthy" after cancelling the workers, which makes every listener report unhealthy, so that check raced with shutdown and could have failed or passed by luck; it now reads the state before stopping anything.

Two things the measurement shows. Listener recovery time is set by the reconnect backoff (1 s, doubling to 30 s), not by the database: 3.4 to 3.7 s here because the outage lasted about 3.5 s, and it would be up to 30 s after a much longer outage (workers poll normally at `PollInterval` meanwhile, so only the wake-up speed-up is delayed, never the work). And a job in flight when the primary dies is re-run after its lease expires, which is the at-least-once contract working.

**What is not proven.** The failover above is a SIGKILL plus a manual promotion with a proxy flip, on one machine and with asynchronous replication, not a real HA manager (Patroni, a cloud failover) with DNS caching or a virtual IP, and at about 10 submits per second the replica had no lag, so "0 acknowledged jobs lost" must not be read as a guarantee: under heavier load an asynchronous replica can lose the last commits, which is a property of the database setup, not of the queue (the driver reports those jobs and does not fail on them). Planned switchover and split-brain were not tried. The half-open TCP case relies on the keepalive settings and was not reproduced. PgBouncer was tested in the two pool modes, once each, on one version (the `edoburu/pgbouncer` image); other poolers (pgcat, Odyssey, RDS Proxy) were not tried, and the proxy test models transaction-mode behaviour rather than any one product.

## 22. Workflows (DAGs of jobs)

**Problem.** Real work is rarely one job: "extract, then clean and enrich in parallel, then load". Clients could chain jobs themselves (each handler enqueues the next), but then nothing guarantees that a step runs only after *all* of its inputs, a failed step leaves the rest of the pipeline in an unknown state, and there is no single place to ask "where is this run?".

**Model.** A workflow is a set of ordinary jobs that share a `workflow_id`; each is a *step* with a name unique inside the workflow, and the edges live in `job_deps (parent_id, child_id)`. Nothing new executes: a step is claimed, leased, heartbeated, retried and fenced exactly like any job. Two new statuses carry the graph: `waiting` (a step whose parents have not all succeeded; the claim index only covers `pending` and `retrying`, so waiting rows cost the claim path nothing) and `cancelled` (terminal: will never run). `jobs.pending_deps` counts the parents that have not yet succeeded. `POST /workflows` validates the whole graph (unique step names, existing dependencies, **no cycle**, at most 200 steps and 50 dependencies per step) and inserts every step and edge in **one transaction**, so a crash leaves either the whole workflow or nothing.

**Release, in the database, atomically.** The hard part is the join: step D needs both B and C, which finish on different workers at the same moment. Everything that changes a workflow step's state is handled by one row trigger on `jobs` (migration 000008) that fires only for rows with a `workflow_id` and only when `status` changes (heartbeats, which only move `locked_until`, never fire it, and a plain job pays just the evaluation of that condition):

| A step becomes | The trigger does |
|---|---|
| `succeeded` | takes one off the counter of every waiting child; the child that reaches 0 becomes `pending` with a fresh `run_at` |
| `failed` or `dead` | cancels every waiting descendant (recursive), recording `upstream step "x" dead` |
| `pending` again from `failed`/`dead` (a replay) | puts the descendants that were cancelled *because of an upstream failure* back to `waiting`, with the counter recomputed from what is true now |

Because the trigger runs inside the transaction that changed the step, **if the completion commits, the release committed with it**: a crash can never strand a child, and there is no separate sweeper to write. Putting it in one trigger instead of into `Complete`, the batched complete, `Fail`, the reaper and `Replay` means one definition that covers whichever statement moved the step.

**Why a counter and a row lock.** Counting "are all my parents done?" at release time is wrong under concurrency: two parents finish in two transactions, each sees the other still running, and neither releases the child. The counter makes the child's row the serialization point: both transactions decrement it, the row lock orders them, READ COMMITTED re-reads the latest value, so exactly one takes it to zero. `TestConcurrentParentsReleaseTheChildExactlyOnce` finishes 24 parents of one join at the same instant, six times over, and the join is claimed exactly once.

**A deadlock the tests found, and the fix.** The trigger locks one parent's children in id order, but `CompleteBatch` completes many parents in one statement, so two batches with overlapping children locked them in different orders. A stress test of 8 concurrent batches over 16 shared children produced **120 deadlock aborts, and 3 batches still had not got through after 20 retries**. "Retry on deadlock" was not an acceptable answer at that rate. The fix is a CTE in `CompleteBatch` that takes the locks of *every* dependent of *every* job in the batch in one pass sorted by id (`ORDER BY id FOR UPDATE`) before the trigger runs; sorted acquisition over overlapping sets cannot deadlock. The same stress test then aborted **0 times in three runs**, and with the CTE's forcing condition removed it aborts 86 times again, so the test guards it. `CancelWorkflow` uses the same sorted pass. What is not covered: the reaper cascades a dead step over its subtree without a pre-lock, so two reapers killing steps with overlapping descendants could still deadlock; Postgres aborts one, the reaper's next tick (10 s) retries, and nothing is lost.

**Failure policy: fail fast.** A step that gives up cancels everything downstream at once instead of leaving it waiting forever; independent branches keep running and the workflow ends `failed`. A retry is not a failure: a `retrying` step keeps its dependents waiting. Replaying the dead step (`POST /jobs/{id}/replay`, unchanged) revives its cancelled descendants. A descendant with two failed parents keeps waiting after only one is replayed. A step the *user* cancelled is not revived by a replay, which is why the two causes are told apart by their `last_error`.

**Cancel.** `POST /workflows/{id}/cancel` cancels every step that has not started. A running step is not interrupted: it finishes, and because its dependents are already cancelled its success releases nothing. A cancel racing with a release is safe either way (`TestCancelRacingWithRelease`).

**Latency between steps.** A released step is runnable at the instant the parent commits, but an idle worker only looks at its next poll. A 12-step chain would pay twelve poll intervals. Two small things remove that: when a workflow step succeeds the worker **nudges itself** to look again immediately (it has a free slot and no round trip is needed), and it asks the store to hint the queues of the steps that were just released (`NotifyReleased`: the existing coalesced `NOTIFY`, section 21) so other idle workers wake too. Both happen after the commit and are hints: polling still finds everything.

**Pickup latency stays honest.** A released step gets `run_at = now()`. Otherwise the time it spent waiting for its parents would be reported as pickup latency and as `oldest_ready_job_age`, and every workflow would trip the SLO.

**Backpressure.** `Admit` is applied to the *root* steps (the ones runnable immediately); waiting steps are not backlog because they cannot run yet. The consequence is that a workflow can release a burst later that was not admitted at submit time. The 200-step cap bounds it, and `max_backlog` still throttles claiming-side growth through the roots of later submissions.

**Idempotency.** `idempotency_key` applies to the whole workflow: each step stores `wf:<len(key)>:<key>:<step>` in the existing per-tenant key namespace (the length prefix keeps key `a` with step `b:c` from colliding with key `a:b` with step `c`), and a retry returns the same workflow with `200`. A retry still succeeds while the queue is full.

**Non-goals.** Steps do not pass data to each other: a step's handler receives only its own payload, so results travel through the handler's own storage. No conditional branches, loops or dynamic fan-out (the graph is fixed at submission), no workflow-level timeout or retry, and no per-workflow name. Those are where a real engine such as Temporal goes further.

**Measured** (`scripts/perf-workflows.sh`, data in `docs/perf/data/workflows.csv`; one shared machine, durable Postgres 16, 5 runs each, medians; the benchmarks are in `test/integration/bench_*_test.go`).

| | Result |
|---|---|
| Plain jobs, 20,000 on 8 workers | 2,290 jobs/s (batching off), 2,295 (on) |
| Workflow steps, 400 random 20-step DAGs (8,000 steps) on 8 workers | 1,163 steps/s (batching off, range 893 to 1,263), 961 (on) |
| One step to the next (a 30-step chain, 4 idle workers, 1 s poll) | steady hop **7.9 ms** polling, **9.6 ms** with notifications |
| The same hop with the worker's self-nudge removed (measurement only, polling) | **about 250 ms** (246 to 257 in 3 runs) |

- **Workflow steps run at about half the throughput of plain jobs** (0.33 to 0.55 of the same run's plain figure, median 0.46). This benchmark mixes two effects and does not separate them: random DAGs with an edge probability of 0.15 have limited parallelism (a critical path of several steps), and every step costs more writes (inserted as `waiting`, updated to `pending` by its last parent, claimed, completed, plus one counter update per incoming edge). Both are consistent with the gap; neither was isolated.
- **The self-nudge is what makes a hop fast, not NOTIFY.** With the worker looking again at once after a step succeeds, the steady hop is about 8 ms whether or not notifications are on (the ranges overlap: 5.2 to 10.9 vs 5.6 to 11.2). Without it, a hop waits for the next of four workers' jittered 1 s polls, about 250 ms, roughly 30 times slower. Notifications help only the *first* step of a workflow (28.0 ms per hop in total with polling against 10.6 with notifications, because the first step waits for a poll); in this benchmark a released step is always taken by the worker that just finished its parent. They would matter more when released steps land in a queue served by other workers, which was not measured.
- **Batching and workflows: no consistent effect.** Per-run differences were +5%, -25%, +38%, -12% and -17%. A first set of runs had batching lower every time, and this set contradicts it, so no claim is made either way. Batching does delay each completion until its group commits, which lengthens a dependency chain, but the size of that effect was not resolved on this machine.
- **Plain jobs pay almost nothing for workflows existing.** This needed two rounds. The first design locked dependents with a sorted pre-lock on *every* `CompleteBatch`; `EXPLAIN ANALYZE` showed the statement about 4.6x more expensive to execute and 10x more to plan (2.0 ms against 0.44 ms for 25 jobs), and a statement benchmark on a Postgres with `fsync=off` showed it slower in 7 of 7 rounds (median +26% per job). Full-fleet throughput runs could not show it (the old code alone swung from 1,092 to 2,262 jobs/s). The fix: `job.Ref` carries a hint (taken from the claim) that the job is a workflow step, and a batch with none runs the exact pre-workflow statement. Afterwards the batched statement measured 95.3 µs per job on the old code and 100.1 on the new (paired differences from -60% to +121%, i.e. not resolvable from noise), and a single `Complete` was +7% on a spread of -15% to +61%. The trigger does not appear in the plan for plain jobs, because its condition is false. Whatever remains is the wider row and the trigger condition; it could not be resolved below roughly 10% on this machine.

**Verified on the real stack** (Compose, migration 8 applied to an existing database that already held data): `make smoke` submits a diamond over HTTP and checks it ran in dependency order, and `make chaos-docker` now also submits 100 four-step workflows (1 s steps, so kills land mid-step) while SIGKILLing worker and scheduler containers: 9 kills, **100 of 100 workflows succeeded, 28 workflow steps were interrupted and recovered, no step was left waiting or cancelled**. A first version of that check used 0.1 s steps and passed without a single step ever being interrupted (the report said "recovered: 0"), which is why the script now warns when no workflow step was interrupted. Running it also found that `TRUNCATE jobs` is now refused (`job_deps` references `jobs`), so every script that resets the table now truncates with `CASCADE`; the Kubernetes verification script among them would have failed on CI.

**What is not proven.** Fan-in was tested to 200 parents (the cap) with concurrency, and 60 random DAGs of up to 14 steps ran exactly once in order on 8 workers; larger graphs are capped, not tested. The deadlock-freedom argument covers `Complete`, `CompleteBatch`, `Fail`, `Replay` and `CancelWorkflow`; the reaper path is the exception noted above. A workflow whose database fails over mid-run has not been run (the queue as a whole has: section 21).

## 23. The transactional outbox: webhooks, and enqueue in your transaction

**Problem.** Telling the outside world that a job finished is a *dual write*: the job's new status goes to Postgres, the notification goes to someone else's HTTP endpoint, and no transaction spans both. Publish after the commit and a worker that dies in between loses the event for good. Publish before it and you announce something that may roll back. The same trap exists on the way in: an application that commits its own row and then calls `POST /jobs` loses the job if it dies between the two, and the reverse order runs a job for a row that never committed.

**The pattern.** Do not write to the second system in the transaction. Write the *intent* to a table in the same database, in the same transaction, and let a separate relay deliver it. The intent exists if and only if the change committed. This has two halves here.

**Writing the event (a trigger).** `jobs.emit_events` (set by `"emit_events": true` on `POST /jobs`, or on a workflow for every step) opts a job in. The trigger `jobs_emit_event` (migration 000009) fires `AFTER UPDATE OF status` with `WHEN (NEW.emit_events AND NEW.status IN ('succeeded','failed','dead','cancelled') AND status changed)` and inserts one `outbox` row per matching, enabled endpoint of the job's tenant. Same reasoning as the workflow trigger (section 22): it is one definition that covers whichever statement moved the job (complete, batched complete, fail, the reaper, a workflow cancel or cascade), it is atomic with that statement by construction, and there is no second place to forget. No endpoint means no row. A retry is not an event: the job is not finished. The payload carries identifiers and outcome (`job_id`, queue, job type, status, attempts, `last_error`, workflow and step), never the job's own payload, which may be large or sensitive. The event id is generated once per event and shared by every endpoint's row; it is what the consumer deduplicates on.

**Fan-out at write time.** One row per (event, endpoint), so each delivery has its own attempts, backoff and dead-letter state and one broken endpoint never holds back another. The cost is that endpoint changes apply only to events written afterwards: disabling an endpoint stops new rows, rows already written are still delivered, and deleting it drops its queued rows (`ON DELETE CASCADE`).

**Delivering (the relay).** `outbox.Relay` runs inside the scheduler binary, in every replica (no leader needed: `SKIP LOCKED` gives each replica its own rows). It follows the same shape as the job claim:
- *Claim is one short statement and holds nothing open.* It selects due rows (`status='pending' AND next_attempt_at <= now()`) with `FOR UPDATE SKIP LOCKED` and **pushes `next_attempt_at` out by a lease**, so no transaction or connection is held while HTTP runs. A relay that dies mid-delivery needs no reaper: its rows simply become due again when the lease runs out and another relay delivers them.
- *`attempts` is incremented at claim time*, so a receiver that hangs the relay still spends an attempt each time and cannot be retried forever.
- *Only as many rows as free slots are claimed*, so a claimed row starts at once and its lease cannot expire while it waits for a slot. The lease is also forced above the HTTP timeout; otherwise a second relay could deliver the same row concurrently.
- *Outcome.* A `2xx` marks the row `delivered`. Anything else (another status, a timeout, a refused connection, a redirect) schedules a retry with the same jittered exponential backoff as jobs (10 s base, 1 h cap), and after `OUTBOX_MAX_ATTEMPTS` (10) the row is `dead`. `POST /webhooks/{id}/redrive` returns an endpoint's dead rows to pending with a fresh budget once the receiver is fixed.
- *A failure is fenced, a success is not.* A failed attempt is recorded only `WHERE id = $1 AND attempts = $2 AND status = 'pending'`, so a stale relay (its lease expired and a second relay has the row) cannot reschedule or dead-letter a row a newer attempt owns (`TestStaleFailureDoesNotDisturbANewerAttempt`; with the fence removed that test fails). A success is recorded whatever `attempts` says, because it happened: the event *was* delivered, and the newer attempt's own write will find the row delivered and do nothing. This differs from jobs on purpose: a job's result is the work of one owner, an acknowledgement is just a fact.
- *In-flight deliveries survive shutdown.* They run on a context detached from SIGTERM (bounded by the HTTP timeout), so shutting down a relay does not turn a success into a redelivery.

**Delivery is at least once, and unordered.** The window is real: the receiver answers `2xx`, the relay dies (or the database write fails) before the acknowledgement, and the row is delivered again after its lease. Exactly-once is impossible here for the same reason as for jobs (section 11). Events of one job can also arrive out of order, because rows are independent and a replayed job emits `failed` and later `succeeded`; strict per-job ordering would need head-of-line blocking per endpoint, which this design does not pay for. Receivers deduplicate on `X-Webhook-Id` and treat the event's status as the latest known, not the only one.

**Signing.** Each delivery carries `X-Webhook-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<body>")>`. The timestamp is inside the signed text so a captured request cannot be replayed with a fresh one; `outbox.Verify` is the reference receiver (constant-time compare, tolerance window). The secret is generated by the server, returned once, and **stored in the clear** because the relay must read it to sign: unlike an API key it cannot be hashed. Database read access therefore means the ability to forge a tenant's webhooks; wrapping the secret in a KMS-held key is the fix if that matters.

**SSRF.** A webhook URL is tenant-supplied and the relay is a trusted server that will connect to it, so a tenant could aim it at an internal service or at the cloud metadata address and read the answer back through the delivery diagnostics. Defences, none of which is sufficient alone: registration requires `https` and rejects credentials and fragments; the real check runs **at dial time, on the resolved IP** (a hostname that is public at registration can resolve to a private address later: DNS rebinding), refusing loopback, RFC 1918, `fc00::/7`, link-local (which covers 169.254.169.254), carrier-grade NAT, multicast and unspecified addresses, with IPv4-mapped IPv6 unmapped first; the client ignores `HTTP(S)_PROXY` (a proxy would receive the dial instead of the target); and redirects are not followed (a public URL could bounce to an internal one). `WEBHOOK_ALLOW_PRIVATE` lifts all of it for development and tests and logs a warning at startup. `TestRelayRefusesPrivateAddressesAndRedirects` fails if either the dial check or the redirect rule is removed.

**Enqueue side.** `Store.EnqueueTx(ctx, tx, job)` inserts the job inside the caller's own transaction, so an application that shares this database commits its rows and the job together or not at all (`TestEnqueueTxIsAtomicWithTheCallersWrites`, and `TestEnqueueTxThroughRealWorkers` with real workers). Nobody is notified when the caller commits (the store cannot know when that is), so a worker finds the job at its next poll unless the caller calls `Announce(job)` after the commit. The jobs table is the outbox here, and workers are the relay.

**Alternatives rejected.**
- *`LISTEN/NOTIFY` as the event channel:* notifications are lost when nobody listens or a connection drops (section 21). Fine for a wake-up hint, wrong for an event someone relies on.
- *Change data capture (Debezium and a broker):* the robust industrial answer, but it adds a replication slot, a connector and a broker to operate; a polling relay over an indexed table is enough at this scale and is one goroutine.
- *A callback URL on each job:* it needs no registry, but every submission then carries an SSRF-relevant URL, there is no place for a secret, and retries and dead-letters would still need a table.
- *Publishing from the worker after `Complete`:* the dual write again; it loses events on a crash between the two.

**What it costs plain jobs.** Nothing is written for a job that did not opt in, but the trigger's `WHEN` condition is evaluated on *every* status change, including every claim and every completion. Measured by `scripts/perf-outbox.sh` (`docs/perf/data/outbox-trigger.csv`): 20,000 `UPDATE`s to a terminal status inside one server-side loop (so the trigger's own cost is not buried in network and commit time), trigger enabled and disabled alternating, 10 rounds. **Enabled was slower in 9 of 10 paired rounds, by a median of 7.8 µs per update** (medians 45.5 µs enabled, 40.4 µs disabled: about +24% of a bare in-transaction update, with a spread from -37% to +130% between rounds). An earlier hand-run of the same loop on a server with `fsync=off` (`docs/perf/data/outbox-trigger-fsyncoff.csv`) gave +4.4 to +9.6 µs, 6 of 6 rounds. A job has two status changes that the condition sees (claim, completion), so about 16 µs of server time per job, against roughly 1 ms for a real completion with its round trip and commit: on the order of 1 to 2%. That is below what whole-fleet throughput can resolve on this machine (about 10%), so no fleet figure is claimed. A first attempt to measure it through the completion benchmark with the commit included swung between 335 and 2,041 µs per `Complete` across rounds (the same code, with and without the trigger; `docs/perf/data/outbox-complete-noisy.csv`) and showed nothing useful, which is why the loop above exists.

**Relay throughput.** `BenchmarkRelayThroughput` (`docs/perf/data/outbox-relay.csv`, 3 runs, medians; 5,000 events to a local receiver that answers at once, durable Postgres 16, so this is the relay's own ceiling, not a real receiver's speed). Each setting runs twice back to back, once with every ack as its own `UPDATE` and commit (`SingleAcks`, how the relay first worked) and once with the acks group-committed (`acker.go`, now the default), so each pair shares the machine's conditions:

| Delivery concurrency | Connection pool | Single acks, events/s | Batched acks, events/s | Ratio (range over the 3 runs) |
|---|---|---|---|---|
| 1 | 100 | 175 | 109 | 0.62x (0.57 to 1.06) |
| 4 | 100 | 321 | 280 | 0.87x (0.70 to 1.35) |
| 16 | 100 | 731 | 814 | 1.11x (0.84 to 1.24) |
| 64 | 100 | 1,891 | 2,482 | 1.31x (1.07 to 1.38) |
| 16 | 5 (the scheduler's pool) | 590 | 924 | 1.57x (1.14 to 2.16) |
| 32 | 5 | 920 | 1,809 | 1.97x (1.53 to 2.93) |
| 64 | 5 | 1,038 | 2,761 | 2.66x (2.01 to 2.66) |

**What the acks cost, and the fix.** With single acks every delivery commits its own result, so at the scheduler's pool of 5 *the pool, not the concurrency setting, was the limit* (590 events/s at 16 in flight, 1,038 at 64). `acker.go` is the same group commit the workers use for job completions (section 19): one flusher goroutine writes whatever acks have accumulated in a single `UPDATE ... WHERE id = ANY($1)`, then immediately whatever accumulated while that write ran. There is no timer, so a lone ack is written at once and an idle relay adds no latency; the batch size follows the commit latency by itself. A delivery goroutine waits for its batch to commit before it frees its slot, so a batch is never larger than the concurrency, and shutdown draining is unchanged. Failures are not batched (they are the rare path, and their fence is per row). **At the scheduler's pool, batching is worth 1.6x at 16 in flight, 2.0x at 32 and 2.7x at 64, and the default delivery concurrency went from 16 to 32** (so the default is about 590 to 1,809 events/s per replica: 3.1x); where the pool is not the limit it gives nothing: with a pool of 100 and 1 to 16 in flight the ratios straddle 1 (the single-ack numbers themselves swing 2x between runs, 99 to 194 events/s at concurrency 1, so the 0.62x there is noise-dominated and shows no proven cost). The same trade-off the worker's batching showed: it pays when commits are the bottleneck and enough work is in flight to batch. Mutation-checked: removing the drain loop makes `TestAckerCoalescesWhatArrivesDuringAWrite` fail with flush sizes `[1 1 1 1 1 1 1 1 1 1]`; that test holds the first write open with a row lock, so "a write is in flight" is deterministic rather than a timing guess. `jobscheduler_outbox_ack_batch_size` shows the batch sizes in production. One replica at the new defaults still delivers well below the 2,000 or more jobs per second a fleet can finish, so a workload where *every* job emits events needs more scheduler replicas (each has its own pool and its own rows) or a larger `scheduler.maxConns`; the lag gauge `jobscheduler_outbox_oldest_due_seconds` and its alert exist to tell you when you are in that situation. An earlier version of this section reported 475 events/s at 16 in flight and a pool of 5 for single acks; this run of the same configuration gave 590 (the three runs ranged 558 to 796): the machine swings that much between sessions, which is why each pair above is back to back.

**Verified.** `TestEventsSurviveReceiverOutageAndRelayCrash` (`test/integration`): 300 jobs finish through three real workers (every fifth fails permanently), the receiver answers 500 to 15% of requests and then goes fully down for 0.7 s, one relay "dies" holding 40 leased rows, two relays run; afterwards the receiver has accepted exactly one event for each of the 300 jobs with the right outcome, every signature verified, none dead-lettered (one run: 1,496 attempts failed and were retried, 0 duplicates). Mutation-checked: acknowledging a delivery even when it failed makes it fail with the receiver holding 33 of 300 jobs' events; removing the lease push from the claim fails `TestConcurrentRelaysDeliverEachEventOnce`; removing the failure fence, the dial check, the redirect rule, the opt-in condition, the terminal-status condition or the endpoint filter each fails its own test. Alert rules are unit-tested with `promtool` and mutation-checked. The first version of the stale-failure test passed even with the fence removed (the row was already delivered by then), so it was rewritten to keep the newer attempt in flight; and a test whose handler blocks must release it on failure or the failing run hangs instead of reporting (a defer-ordering bug found while mutation-checking).

**On the real stack** (`docs/perf/data/outbox-chaos.txt`). `make smoke` registers the bundled `jobctl webhook-sink` as a receiver, finishes three jobs that opted in (two succeed, one fails for good) and checks that the sink received exactly those three, signed, and that the outbox holds `job.succeeded=2, job.failed=1`; with `OUTBOX_RELAY=false` it fails at the delivery check (and the row check still passes, which is the point: the rows are written whether or not anything delivers them). `make chaos-docker` now also opts its 4,000 jobs and 100 workflows in (4,400 events) and SIGKILLs worker and scheduler containers, relays included, then compares the sink's set of event ids with the database's: **9 kills, 4,400 of 4,400 delivered, none missing, none unknown, none dead-lettered, every signature valid**. Three runs taught three things:
- *The first run passed and still found a bug.* Every event arrived, but the median delay from event to delivery was **62 seconds** (worst 111): delivery ran at a constant 288 to 320 events per 10 seconds, about 16 per second per relay. `Run` slept a whole poll interval whenever all 16 delivery slots were busy (which they are right after claiming 16 rows), so a relay did one batch per second. The benchmark had not shown it because it used a 5 ms poll, shorter than a delivery. `Run` now reserves slots first (blocking for one, never sleeping while work is queued) and claims exactly that many; the benchmark keeps the default 1 s poll; `TestRunKeepsSlotsBusyWhileWorkIsQueued` runs a relay with a one-hour poll and fails (4 of 60 delivered) if the loop sleeps while work is queued. After the fix the median delay was **0.51 s, p95 0.99 s, worst 1.09 s**, which is the idle poll (1 s) doing what it was designed to do.
- *Killing a relay rarely strands anything when deliveries take a millisecond*, so run 2 (9 kills, two of them schedulers) had no event that needed a second attempt, and proved little about relay recovery. The script now warns when that happens, and the sink has a delay (`SINK_DELAY`): it holds each delivery 400 ms and records it even if the sender is gone.
- *With that delay, run 3 shows the at-least-once window for real.* 8 kills, two of them schedulers: **32 events needed a second attempt** (a relay died holding them), the sink received **4,431 deliveries for 4,400 distinct events (31 duplicates)**, and nothing was lost.

**After the acks were batched** (run 4 in `docs/perf/data/outbox-chaos.txt`, one run, default concurrency now 32): `make smoke` still delivers its 3 signed events, and `make chaos-docker` with 8 SIGKILLs delivered **4,400 of 4,400**, none missing or dead-lettered, 32 events needing a second attempt (a killed relay dies holding exactly its in-flight slots: here one relay with all 32 busy, in run 3 two relays with 16 each) and the sink receiving 4,431 deliveries for 4,400 events. Batching the acks does not weaken the at-least-once contract: a delivery whose batch had not committed when the relay died is simply redelivered, like a single ack that was not written. The event-to-delivery latency median was 6.2 s (p95 11.7 s, max 39.6 s) against 21.7 s in run 3, but concurrency (16 to 32 slots) and acks changed together, so two more runs separated them: the batched code at 16 slots gave a median of 20.5 s (p95 37.1 s, max 59.5 s), run 3's figure again, and a repeat at 32 slots gave 6.4 s (12.1 s, 39.8 s), run 4's again (runs 5 and 6 in the data file; one run each, so differences of a second or two mean nothing). So the drop came from doubling the slots (with a 400 ms hold, 2 relays x 16 slots deliver at most 80 events/s and x 32 at most 160, and the backlog drains faster than it grows), and **the acker contributed nothing to it** here: the sink's hold bounds the rate and the ack batches are mostly of 1. The acker's measured gain is the pool-5 benchmark above, not this latency. `jobscheduler_outbox_ack_batch_size` reached Prometheus (172 batched writes carried 560 acks in that run, mostly batches of 1: a slow sink spaces the acks out).

**What is not proven or not done.** No per-endpoint concurrency cap: a hung receiver holds delivery slots for up to the timeout per attempt; the harm is bounded (a failed row is rescheduled behind older due rows, `TestHungEndpointDelaysOthersByAtMostItsTimeout`) but a cap would remove it. No per-job ordering. Cron-created jobs do not emit events yet (schedules have no `emit_events`). The relay was exercised against local `httptest` servers, not against the internet, TLS-terminating receivers or a real DNS rebinding attempt (the dial check is unit-tested on addresses and integration-tested against loopback). Delivery latency has a floor of the relay's idle poll (1 s by default) because nothing wakes it; a `NOTIFY` hint (section 21) could, and was not added. A database failover during delivery was not run for the relay (the queue as a whole was, section 21). The Helm chart's webhook egress rule (`networkPolicy.webhooks`, the scheduler-only allow for public addresses on 443 that the default-deny posture otherwise makes necessary) is covered by render tests, but delivery through it was not run on a real cluster; the chart's `NOTES.txt` warns when the relay is on and the rule is off. Found while checking this: the chart as first written would have silently blocked every webhook under its own NetworkPolicy.


## 24. The Tenant operator (a Kubernetes controller)

**The gap.** A tenant in this system is not a service, it is rows: an `api_keys` row per key (SHA-256 hash only) and a `queue_limits` row per queue. Creating one means a person running `jobctl create-key` and `jobctl limits set` against the production database and pasting the key, once, into whatever needs it. That is neither declarative nor reviewable nor GitOps-friendly, and the only record that a tenant exists is the database. A Helm value cannot express "this tenant, these limits, a key delivered to this namespace" because the key must be *generated and handed over*, and revoked when the tenant goes. That is reconciliation, which is what a controller is for.

**What it is.** `operator/` is a separate Go module with one custom resource, `Tenant` (`jobscheduler.dev/v1alpha1`), and one controller:

```yaml
apiVersion: jobscheduler.dev/v1alpha1
kind: Tenant
metadata: {name: acme}
spec:
  limits:
    - {queue: default, maxRunning: 4, ratePerSecond: 500m}
    - {queue: email, maxBacklog: 100}
```

Applying it creates a Secret `acme-api-key` (data key `apiKey`) in the same namespace, registers that key for tenant `acme`, and writes the two limit rules; `status.conditions` (`Ready`, `KeyReady`, `LimitsSynced`) and the printer columns say how it went. Editing the spec edits the rules; deleting the Secret rotates the key; deleting the Tenant revokes the keys, removes the rules and deletes the Secret (`deletionPolicy: Retain` leaves all three).

**The ordering is the design.** Reconcile is level-triggered and repeatable, so every step may run twice and any crash between two steps is repaired by the next pass:
1. *Finalizer first.* No external side effect can happen to a Tenant that Kubernetes could forget; a delete that arrives while the operator is down waits for it.
2. *Secret before database.* The database keeps only the key's hash, so a key that was registered but whose plaintext was never stored is gone for good. The operator generates the key, stores it in the Secret (create-if-absent), and only then registers its hash (`ON CONFLICT DO NOTHING`, `queue.RegisterAPIKey`). A crash between the two leaves a Secret whose key the next pass registers.
3. *Register the new key, then revoke the old ones.* Rotation never leaves a tenant with no working key; only keys named `k8s/<namespace>/<name>` are revoked, so keys made by hand with `jobctl` are untouched.
   **The overlap window (`spec.rotationGracePeriod`, default 0 = revoke at once, at most 168 h).** With a grace period the old key keeps working for that long, so a consumer that still holds it (an env var read at start, a cached copy) has time to pick up the new Secret. `queue.Store.RetireSupersededKeys` does it in one statement: a key is *superseded* when the next key under the same name was registered (that key's `created_at`), and it is revoked once `now() - superseded_at >= grace`. Decisions: (a) **counted from the successor, not from the newest key**: if keys rotate twice inside one window, the first key still gets exactly one grace period after it was replaced; counting from the newest would silently extend it (`TestRetireSupersededKeysCountsFromEachKeysSuccessor`, and a mutation to `max()` fails it). (b) **No migration, no new column**: `api_keys.created_at` already says when a key was registered, and the hot path (`TenantForKey`: `revoked_at IS NULL`) is unchanged, so authentication costs nothing extra. (c) **The database clock decides**, as everywhere (`now()` in SQL), never the operator's. (d) **Stateless**: nothing is stored about "pending"; every reconcile recomputes it, so an operator restart or a crash loses nothing. The call also returns how many keys are pending and when the first is due; the controller requeues at that deadline plus a second instead of waiting for the resync (10 min by default), publishes `status.retiringKeys`, and announces the window in one event (not on every resync). (e) A key with no successor (the Secret was restored to an older key) is revoked at once: there is nothing for it to overlap with, and it must not stay pending forever. (f) **Deleting a Tenant revokes every key, including one still inside its window**: the grace period is for rotation, not for keeping access after the tenant is gone. (g) The cap of 168 h is a judgement, not a measurement: a leaked key stays valid for the whole window, so the window should be short; it is enforced in the CRD (CEL) and again in the controller. (h) **The window starts when the operator notices, not when you delete the Secret.** The controller does not watch Secrets (watching would need `list` and `watch` on every Secret in the namespace, and RBAC cannot restrict that by label), so a deleted Secret is noticed at the next resync (`operator.resync`, default 10 minutes) or when the Tenant itself is updated: `kubectl annotate tenant X jobscheduler.dev/touched=...` reconciles it at once (measured: new Secret after 1.2 s on a 15 s resync). I found this while measuring the grace period: the first version of my timing check counted from the delete and was 15 s "late", which was the resync; the database timestamps (successor registered to old key revoked) showed the revoke 41 s after the successor was registered with a 40 s window, as designed, and the script now times from those. The docs said "delete the Secret to rotate" without this delay before; for a leaked key it matters. (i) What it cannot do: the old *plaintext* is gone from the cluster once the Secret is deleted, so only a consumer that already holds it benefits, and it does not help a consumer that reads the Secret late.
4. *Limits last,* converged by diff: rules already equal are not rewritten, so the limits of a settled tenant cost one `SELECT` per resync, and the Tenant object gets no API write (`TestProvisionsKeySecretAndLimitsAndSettles` compares the Tenant's `resourceVersion`; `TestSyncLimitsConverges` fails if the operator's normalisation of the default burst ever drifts from `SetLimit`'s).

**Decisions worth defending.**
- *A separate module.* client-go and controller-runtime bring 81 modules that the services' module graph does not contain (356 modules against 301 by `go list -m all`). In their own `go.mod` (with a `replace` to the repository root so the operator uses `internal/queue` itself) they never enter the four service binaries or their Trivy scan. CI lints, tests and `go mod tidy`-checks both modules; the image has its own Dockerfile because its build context must reach both.
- *The operator talks to Postgres directly,* through the same `queue.Store` the API and `jobctl` use, rather than through a new admin HTTP API. An admin API would be a new, highly privileged surface to authenticate and secure; the operator instead holds the same `DATABASE_URL` the API holds (blast radius: it can already do what the API can do to the tenant tables, no more), and 3 pooled connections.
- *Who owns a tenant id.* Two Tenants may name the same `tenantId` (they are namespaced). The oldest wins (ties: namespace/name order); the other reports `TenantIDConflict` and provisions nothing; a deleting Tenant still counts, so a newcomer cannot take an id while the previous owner's cleanup runs; and a loser's delete never deprovisions the owner (`TestTwoTenantsCannotShareATenantID`, and on a cluster, section 6 of `operator-verify.sh`). The conflict is detected after creation, not refused at admission: an admission webhook could refuse it, but would add a serving certificate and an availability dependency to every Tenant write, which this did not seem worth.
- *Secrets get the least access that works.* The controller reads Secrets with the API reader, not the cache (a cache means an informer, which means `list` and `watch` on every Secret in the cluster); the Role grants `get`, `create`, `delete` on Secrets in one namespace (`operator.scope=namespace`, the default; `cluster` opts into a ClusterRole). A Secret the Tenant did not create (it lacks the `jobscheduler.dev/tenant-uid` label) is never read, adopted, overwritten or deleted: it could hold another tenant's key, and registering it would hand that tenant's access to this one. A key registered to a different tenant is refused (`queue.ErrKeyOtherTenant`), and a key someone revoked is reported, never revived.
- *Immutability.* `spec.tenantId` is guarded by a CEL rule in the CRD (`self == oldSelf`), and the same CRD rejects a limit that limits nothing or a burst without a rate, at admission, for every client. CEL cannot see "omitted, then set to something other than the name", so the controller also remembers the effective id in `status.tenantId` and refuses a change (`TestChangingTheTenantIDIsRejected`).
- *The operator owns all of a tenant's rules.* A rule added with `jobctl` is removed at the next resync (default 10 minutes, `operator.resync`); it is the price of declarative. The shared `*` rule and other tenants' rules are never touched.
- *High availability* is two replicas and a `Lease` (controller-runtime defaults: 15 s lease, 10 s renew). Readiness pings the database, so a pod that cannot provision does not look healthy to a rollout.
- *The CRD ships in `templates/`, not `crds/`,* so `helm upgrade` updates it, behind `operator.enabled`, with `helm.sh/resource-policy: keep`: uninstalling the chart must not delete the CRD, because that deletes every Tenant and their finalizers would then revoke real keys. The CRD, deepcopy code and the chart's copy are generated by `scripts/operator-manifests.sh` and committed; CI regenerates them and fails on a diff. With `networkPolicy.enabled` the chart refuses to render until `networkPolicy.kubeApi.cidr` is set, because default-deny would silently block the operator from the Kubernetes API.

**Dependencies (section 13).** `sigs.k8s.io/controller-runtime` v0.25.3 with `k8s.io/{api,apimachinery,client-go}` v0.37.0 (the controller machinery: informers, work queue with backoff, leader election, the manager's health and metrics servers, the fake client for tests) and `sigs.k8s.io/controller-tools` v0.23.0 as a `go tool` (code and CRD generation only; it is not linked into the binary). All in `operator/go.mod`. `github.com/go-logr/logr` bridges controller-runtime's logger to `slog`.

**Verified.** 19 controller tests with the fake client and an in-memory provisioner (crash between Secret and registration, rotation, rotation leaves hand-made keys alone, foreign Secret, unusable Secret, revoked key, conflicts and takeover, both deletion policies, a Secret it did not create survives a delete, tenant id change, limit removal, a zero rate, no write when settled, the grace period: both keys work inside it, it is passed through, the next deadline is requeued, the event is announced once, out-of-range values are refused); 6 provisioner tests against real Postgres (one: a Tenant deleted while a key is inside its window loses it too); 7 new store tests (3 for `RetireSupersededKeys`: inside and after the window, counting from each key's successor, grace 0 and a key with no successor); 6 chart render tests (least-privilege RBAC with no wildcards and Secrets limited to get, create and delete, CRD kept on uninstall, both scopes, refusal to render without the API-server CIDR, the demo Postgres admitting the operator under default-deny); a `promtool` unit test for the alert. Mutation-checked: removing the foreign-Secret guard, the conflict check, the owner guard in the finalizer, the superseded-key revocation, the "write status only when changed" guard, the earliest-successor rule in the retire query (`max()` instead of `min()`) or its no-successor branch, passing grace 0, not recording `retiringKeys`, announcing the window on every pass, the 168 h cap, the next-deadline requeue, the default burst in the provisioner, the CRD's `keep` annotation, or the secrets-verbs restriction each fails its own test. `scripts/operator-verify.sh` (`docs/perf/data/operator-verify.txt`) installs the operator into a kind cluster and checks, against the real API and database: **95 checks, 0 failed** (the last full run had KEDA, the API autoscaler and default-deny NetworkPolicies on; section 5b is the grace period: the old key works inside the window and is revoked 41 s after its replacement was registered for a 40 s window, timed from the database's timestamps, the Tenant's `retiringKeys` goes 1 then 0, a second rotation is triggered by touching the Tenant, and deleting a Tenant revokes a key still inside its window; an operator image that ignores the grace period fails exactly five of its checks and nothing else): the CRD rejecting five kinds of bad spec; a Tenant becoming a key that the real API accepts (`201`, and the job lands under the right tenant) and a made-up key that is refused; drift in a limit and a hand-added rule repaired within the resync; rotation (the old key returns `401`, exactly one key stays active); a conflict, a foreign Secret, and a hand-revoked key staying revoked; `Retain`; a leader killed with SIGKILL, after which a new Tenant is provisioned by the standby in 17 to 21 s over four runs (the Lease expiring, as designed); a Tenant deleted while the operator is scaled to zero, which waits on its finalizer and is then cleaned up (key `401`, rules and Secret gone); events recorded through the `events.k8s.io` RBAC; the metrics Service, and the very series (`controller_runtime_reconcile_errors_total{controller="tenant"}`) that the `TenantReconcileErrors` alert is built on; and a database outage in the middle of provisioning (`ALLOW_CONNECTIONS` off), where the Tenant reports `ProvisioningFailed`, the Secret already exists, and after recovery the *same* key is registered and works, with exactly one key. Run against an operator image mutated to skip `RevokeSupersededKeys` and `Deprovision`, the same script **fails in sections 5 and 10, plus the final cleanup check that section 10's missing cleanup causes, and nowhere else** (6 failed checks, listed in the data file; that run was made when the script had 70 checks), so those checks can fail.

**Found on the way.**
- *The failover check passed for the wrong reason.* The first version "killed the leader" with `kubectl delete pod --force`, and the new Tenant was ready in 1 s. A force-deleted pod's container keeps running for a moment, long enough to reconcile; nothing had failed over (the same trap `OPERATIONS.md` records for worker crashes). It now stops the container with `crictl` and asserts the Lease holder's identity changed; the runs took 19 s, 17 s, 20 s and 21 s.
- *A mutation that does not compile proves nothing.* Two of my first mutation checks printed no result because the mutated source failed to build (an unused variable, an unused import), and my filter looked only for `FAIL`/`ok`. Each was redone with a compiling variant; the status-write guard turned out to have no test at all until the `resourceVersion` assertion was added.
- *The fake client does not convert `StringData`,* so a controller that writes a Secret with `StringData` passes against the real API server and fails (or worse, reads an empty key) against the fake. The controller writes `Data`.
- *`kind load` fails on a multi-platform image* with the containerd image store (`content digest ... not found`); `docker save --platform linux/amd64` and `kind load image-archive` work.
- *hadolint warns on `cd` inside `RUN`* (DL3003) and CI's action fails on warnings; the Dockerfile uses `WORKDIR`.

**What is not proven or not done.** Rotation has an overlap window only when `rotationGracePeriod` is set (default 0: the old key dies in the same pass, so a consumer that has not re-read the Secret gets 401 until it does). The window is per Tenant, not per rotation: there is no way to say "this one rotation, 5 minutes" or to end a window early short of revoking the key by hand with `jobctl`. Webhook endpoints are not managed by the operator: the signing secret is shown once, like a key, but an endpoint has no stable name to make creation repeatable (a `WebhookEndpoint` resource would need one, and the same Secret-first ordering). No admission webhook (conflicts are detected after the fact, above). Only `v1alpha1`: there is no conversion story yet. In namespace scope, conflicts are only visible within the watched namespace (the cache is scoped); use `scope: cluster` to see them all. The Secret is a normal Kubernetes Secret: encryption at rest is the cluster's job. The operator was run on one kind cluster (3 nodes, the demo Postgres). The first runs had KEDA and the API autoscaler off (image pulls from the public registries were too slow that day) and `networkPolicy` off; a later run, after `k8s-verify.sh` passed on the same cluster, had KEDA, the API autoscaler and default-deny NetworkPolicies on, with `networkPolicy.kubeApi.cidr` set to the API server's endpoint, and all of the script's checks passed (73 then, 95 with the grace period): so the operator's egress rule to the API server and its Postgres ingress rule are exercised under a CNI that enforces them (kindnet). That run also found a flaw in the verify script, not in the chart: the check that read `/metrics` through the API server's pod proxy failed, because the metrics ingress rule admits only the `monitoring` namespace and the proxy comes from outside it. The policy was right; the check now reads from a pod in `monitoring` (as Prometheus would) and, when the policy exists, asserts that the same read from `default` is blocked (mutation-checked by widening the policy: the read from `default` then succeeds, so the check would fail). Never run on a managed cloud cluster. There is no `envtest` (a real API server without nodes) layer: the fake client and the real-cluster script bracket it. No per-tenant metrics: a Tenant that is not `Ready` shows in `kubectl get tenant` and `controller_runtime_reconcile_errors_total`, but there is no gauge of Tenants by condition. The 10-minute resync is a cost-versus-drift-detection choice, not measured against a large number of Tenants (each costs a handful of small statements per resync: an `INSERT` that conflicts, a `SELECT`, an `UPDATE` that matches nothing, and a `SELECT` of the limits table; this was not benchmarked).
