# Distributed Job Scheduler

A Postgres-backed job queue and cron scheduler in Go, in the spirit of Sidekiq and a lite Temporal. Clients submit **immediate, delayed, or cron** jobs over HTTP. A fleet of worker processes executes them across machines with **at-least-once delivery, crash recovery, retries with backoff, and graceful shutdown**.

It is built to be explained, not just run: every guarantee below has a test that tries to break it, and the design tradeoffs are written down in [docs/DESIGN.md](docs/DESIGN.md).

```mermaid
flowchart LR
    C[Client] -->|"POST /jobs  (Bearer API key)"| API["api  x N<br/>stateless, HPA"]
    CTL[jobctl] --> API
    API -->|INSERT job| PG[("Postgres 16<br/>jobs, schedules, api_keys")]
    S1["scheduler (leader)<br/>advisory lock"] -->|"INSERT due cron jobs<br/>(idempotent key per slot)"| PG
    S2["scheduler (standby)"] -.->|"tries lock"| PG
    W1["worker x N<br/>KEDA on queue depth"] -->|"claim: FOR UPDATE SKIP LOCKED<br/>heartbeat, complete (fenced)"| PG
    W1 -->|handlers| H["your handlers<br/>(in-process Go funcs)"]
    PROM[Prometheus] -.->|scrape /metrics| API & W1 & S1
    API & W1 & S1 -.->|OTLP traces| TEMPO[Tempo]
    API & W1 & S1 -.->|JSON logs| LOKI[Loki]
    PROM --> AM[Alertmanager]
    PROM & TEMPO & LOKI --> G[Grafana]
```

Postgres is the single source of truth and the only coordination mechanism. API servers and workers are stateless and scale horizontally.

## Guarantees, and the test that proves each

| Guarantee | Mechanism | Proof |
|---|---|---|
| **No job runs on two workers at once** | `SELECT ... FOR UPDATE SKIP LOCKED` claim + a lease + a fencing token on every write | 50 workers, 100,000 jobs, zero duplicate executions, zero lost ([scale_test.go](test/integration/scale_test.go)) |
| **No job is lost** | Durable INSERT; every transition is a committed UPDATE; no in-memory state | Same test, plus chaos below |
| **Crash recovery** | Heartbeats extend a lease; a reaper re-queues expired leases | Real `kill -9` chaos run ([test/chaos](test/chaos/main.go)) |
| **Zombie workers cannot corrupt results** | `complete`/`fail` are fenced on `(id, worker, attempts)` | [store_test.go](internal/queue/store_test.go) `TestStaleWorkerCannotWriteAfterReclaim` |
| **Retries with backoff** | Exponential backoff with equal jitter, `max_attempts`, then `dead` (DLQ), manual replay | [worker_test.go](test/integration/worker_test.go) |
| **Graceful shutdown** | SIGTERM stops claiming, drains in-flight jobs, releases stragglers without burning an attempt | Verified on the real process and in tests |
| **Cron never double-fires** | Row locks (`SKIP LOCKED`) + unique per-slot idempotency key; leader election is only an optimisation | 6 schedulers with election **disabled** produce exactly one job per slot ([scheduler_test.go](internal/scheduler/scheduler_test.go)) |
| **Idempotent submit** | `UNIQUE (tenant_id, idempotency_key)` | 50 concurrent submits create one job |
| **One tenant cannot starve the rest** | Per-tenant concurrency caps, token-bucket dispatch rate limits, and 429 backpressure, enforced under a row lock | 16 concurrent claimers never exceed a cap of 5; a mutation test proves the test catches a broken lock ([limits_test.go](internal/queue/limits_test.go)) |

> **At-least-once, not exactly-once.** A worker that is paused (GC, VM freeze) can keep running a handler after its lease expired and the job was reclaimed. The fence guarantees only one *result* is recorded; it cannot undo side effects. **Handlers must be idempotent.** This is the honest contract of every at-least-once queue.

## Quickstart

### With Docker (full stack: Postgres, API, workers, schedulers, Prometheus, Alertmanager, Grafana, Loki, Tempo)

```bash
make up                       # builds the 4 distroless images and starts everything
export JOBCTL_API_KEY=$(make -s key)
make build                    # builds ./bin/jobctl for the host
export JOBCTL_URL=http://localhost:8080

./bin/jobctl submit -type flaky -payload '{"succeed_on_attempt":3}'      # fails twice, then succeeds
./bin/jobctl get -wait <job-id>                                          # watch the retries
./bin/jobctl schedule create -name hello -cron '*/5 * * * *' -tz America/New_York -type log -payload '{"hi":1}'
```

Grafana: <http://localhost:3000> (dashboard "Job Scheduler"). Prometheus: <http://localhost:9090>. `make down` removes everything.

### Without Docker

```bash
export DATABASE_URL='postgres://postgres@localhost:5432/jobs?sslmode=disable'
make dev-up                   # migrates, then runs api + worker + 2 schedulers as local processes
./bin/jobctl create-key -tenant demo
```

### Built-in demo handlers

`noop`, `sleep` (`{"seconds":2}`), `fail` (`{"permanent":true}`), `flaky` (`{"succeed_on_attempt":3}`), `log`. Real applications register their own with `worker.Registry.Register(type, func(ctx, job) error)`; see [internal/handlers](internal/handlers/builtin.go).

## API

| Endpoint | |
|---|---|
| `POST /jobs` | Submit: `type`, `payload`, `queue`, `priority`, `delay_seconds` / `run_at`, `max_attempts`, `timeout_seconds`, `idempotency_key`. `201` created, `200` if the idempotency key already existed. |
| `GET /jobs/{id}` | Status, attempts, `last_error`. `404` for other tenants' jobs. |
| `POST /jobs/{id}/replay` | Re-queue a `dead` or `failed` job with a fresh attempt budget. For a workflow step it also revives the downstream steps that were cancelled because of it. |
| `POST /workflows` | Submit a DAG: `steps` (each `name`, `type`, `depends_on`, and the usual `queue`, `priority`, `payload`, `max_attempts`, `timeout_seconds`) and an optional `idempotency_key` for the whole workflow. Validated for unknown dependencies and cycles. Steps with no dependencies run at once; the rest wait for **all** their parents. `201` created, `200` for a repeated key, `400` for an invalid graph, `429` when a root step's queue is full. |
| `GET /workflows/{id}` | Workflow status (`running`, `succeeded`, `failed`, `cancelled`) and every step's status, attempts and `depends_on`. |
| `POST /workflows/{id}/cancel` | Cancel every step that has not started; running steps finish. |
| `POST /webhooks`, `GET /webhooks`, `GET/PATCH/DELETE /webhooks/{id}` | Register a receiver (`https` URL, optional `events` filter) for job events. The signing secret is returned **once**, in the creation response. Jobs and workflows opt in with `"emit_events": true` on submit. |
| `GET /webhooks/{id}/deliveries`, `POST /webhooks/{id}/redrive` | Each event's attempts and `last_error` (`?status=pending\|delivered\|dead`); put the endpoint's dead events back in the queue after fixing the receiver. |
| `POST /jobs` backpressure | `429` with `Retry-After: 5` when the tenant's queue hit its `max_backlog`. A retry of an already accepted `idempotency_key` still returns `200`. |
| `POST/GET/PATCH/DELETE /schedules` | Cron schedules: timezone-aware, misfire policy `fire_once` / `skip` / `fire_all`, pause/resume. |
| `GET /healthz`, `/readyz`, `/metrics` | Liveness (never touches the DB), readiness (DB ping, fails while draining), Prometheus. |

Auth is `Authorization: Bearer <key>`. The tenant always comes from the key, never from the request body.

Job states: `pending → running → succeeded`, with `retrying` (waiting for backoff), `dead` (retries exhausted, the DLQ), and `failed` (permanent error). See the state diagram in [docs/DESIGN.md](docs/DESIGN.md#3-job-state-machine).

## Fairness, rate limits and backpressure

Three optional limits per `(queue, tenant)`, set with `jobctl limits`:

```bash
jobctl limits set -queue default -tenant acme -max-running 20 -rate 50 -burst 100 -max-backlog 10000
jobctl limits set -queue emails -rate 10          # "*": every tenant without its own rule shares 10 jobs/s
```

- **`-max-running`** caps concurrent jobs, **`-rate`/`-burst`** is a token bucket on dispatch (protects a downstream API), **`-max-backlog`** makes the API return `429 Retry-After` instead of letting the queue grow without bound.
- Enforced exactly: the rule row is locked during a claim, so concurrent workers cannot race the cap or the bucket. Queues without rules pay nothing.
- Real-process check: with `max_backlog 3` and no workers, submissions 1 to 3 got `201` and 4 and 5 got `429 Retry-After: 5`; with workers started and `max_running 2`, never more than 2 jobs ran at once.

Design and tradeoffs: [DESIGN.md section 18](docs/DESIGN.md#18-per-tenant-limits-and-backpressure-rate-limited-queues); tuning: [OPERATIONS.md](docs/OPERATIONS.md#limits-and-backpressure).

## Failure demo

`make chaos` runs the real `worker` and `scheduler` binaries and `SIGKILL`s them at random while work flows, then checks the invariants. Output of an actual run (20,000 jobs, a worker killed every second, a scheduler every 4 seconds):

```
chaos: 20000 jobs, 6 workers, 2 schedulers; SIGKILL a worker every 1s, a scheduler every 4s
  t=  3s  succeeded=862    outstanding=19138  kills=3
  t= 21s  succeeded=10906  outstanding=9094   kills=26
  t= 42s  succeeded=20000  outstanding=0      kills=52

=== chaos report ===
elapsed:           46s
processes killed:  52 (SIGKILL)
jobs submitted:    20000
jobs succeeded:    20000
jobs dead/failed:  0 / 0
jobs lost:         0   (rows missing or never finished)
jobs recovered:    484   (needed >1 attempt: their worker was killed mid-job)
cron slots fired:  46   duplicates: 0   gaps: 0
PASS: nothing lost, nothing double-fired
```

484 jobs were mid-flight when their worker died. Each lost its lease, was re-queued by another worker's reaper, and ran again. Every cron second was fired exactly once through 12 scheduler crashes. Reproduce it with `make chaos` (local processes; needs `ADMIN_DATABASE_URL`), or `go run ./test/chaos -help`.

The same game against **containers** (`make up`, then `make chaos-docker`), output of an actual run:

```
chaos: 4000 jobs + cron every 2s; SIGKILL one container every 2s for 40s, then recovery
  t=  1s succeeded=200    killed=1 (last: worker-2)
  t= 26s succeeded=3941   killed=8 (last: scheduler-2)
=== chaos report ===
containers SIGKILLed: 11
jobs succeeded: 4000   dead/failed: 0   not finished: 0   recovered (attempts>1): 59
cron slots fired: 30   duplicates: 0   gaps: 0
PASS: nothing lost, nothing double-fired
```

And a graceful stop: with 8 jobs of 12 seconds running, `docker compose stop worker` took 12.2 s, both workers **exited 0** (not 137), and all 8 jobs succeeded on their first attempt. In Kubernetes, `kubectl delete pod -l app.kubernetes.io/component=worker --force` plays the same game (not run here).

## Performance

Everything in this section was **measured by [scripts/perf-collect.sh](scripts/perf-collect.sh)** against the containerized stack and drawn by [scripts/perf-charts.py](scripts/perf-charts.py); the raw data and how to read it are in [docs/perf](docs/perf/README.md) and nothing on a chart is typed in. The machine is a single WSL2 box (12 logical CPUs) running Docker Compose with Postgres 16 at its **durable defaults (`fsync=on`)**, with k6 and the load sharing it. Read these as the *shape* of the system on commodity hardware, not as a capacity claim.

| Headline (this run) | |
|---|---|
| Burst absorbed | **60,000 jobs** inserted at once, drained by 4 workers in **47 s** (about 1,300 jobs/s average, 1,500 peak) |
| Submit latency | p95 **12 to 17 ms** from 100 to 500 req/s, no failures, no throughput lost |
| Drain throughput | **975 jobs/s** with 1 worker, peaking at **3,319 jobs/s** with 4 (medians of 3 runs) |
| Crash resilience | 11 containers SIGKILLed mid-run: **6,000 of 6,000 jobs completed**, 111 recovered after their worker died, 0 cron duplicates |

### A burst arrives and is absorbed

![The platform's own metrics during a 60,000-job burst: queue depth, throughput, per-worker claim rates and the age of the oldest runnable job](docs/images/perf-burst-metrics.png)

Queue depth jumps to about 51,000 and falls to zero in under a minute while throughput ramps to about 1,500 jobs/s. The oldest runnable job's age is the single best "are workers keeping up?" signal: it grows while the backlog drains, then drops to zero. The third panel shows two workers claiming far more than the other two for about 30 s. **I first wrote that this was not a metrics artifact and that I did not know why; both halves were wrong, and the investigation is in [the next section](#a-burst-on-freshly-started-workers-a-cached-query-plan-and-a-metrics-artifact).** It was two separate things: a real slowdown on freshly started workers (a cached query plan, now fixed) and a Prometheus artifact that exaggerated it. This chart is from before the fix and is kept as the original record.

The same burst, as it appears in the Grafana dashboard that ships with the repo:

![Grafana panel: queue depth by status rising to 51 thousand pending jobs and draining to zero](docs/images/grafana-burst-panel-queue-depth-by-status.png)
![Grafana panel: throughput in jobs per second rising to about one thousand per second (a one-minute rate window)](docs/images/grafana-burst-panel-throughput-by-outcome-jobss.png)

(The dashboard uses a 1-minute rate window, so its peak looks lower than the chart above, which uses 20 s.)

### Throughput by number of workers

![Backlog drain throughput by worker containers: 975, 1,834, 3,319 and 2,711 jobs per second for 1, 2, 4 and 8 workers](docs/images/perf-drain-throughput.png)

A backlog of no-op jobs is preloaded and drained. Throughput scales to 4 workers and then **falls**: every job costs one durable commit, and one Postgres commits for all of them, so past the peak extra containers only add contention. This is the first limit you hit, and the next section is my attempt to relieve it ([docs/OPERATIONS.md](docs/OPERATIONS.md#what-breaks-first)). (The fall itself did not reproduce in the later batching sweep, where the baseline kept rising from 3,234 to 3,997 jobs/s between 4 and 8 workers; flattening and run-to-run variation are the robust findings, not the exact dip.) Real jobs spend their time in handlers rather than the queue, so real-world scaling is far better than no-op numbers suggest.

### A burst on freshly started workers: a cached query plan, and a metrics artifact

![Drain time and per-second throughput for a 60,000-job burst on freshly started workers, before and after forcing custom query plans](docs/images/perf-cold-burst-plan-cache.png)

The uneven claims in the first burst chart turned out to be two independent things. The method was to stop trusting Prometheus and read each worker's own "job finished" log lines, second by second.

**1. A metrics artifact (fixed).** Reproducing the burst, the logs showed all four workers sharing the work evenly (15,221 / 14,986 / 14,871 / 14,922 jobs, equal rates from the second second) while Prometheus showed the least busy worker at 41 to 60% of the busiest for about 14 s. Two reasons: a 20 s `rate()` window needs 20 s to fill, and a worker that has never claimed anything has no `jobs_claimed_total` series until its first claim, so everything before the first scrape is invisible and the first window is extrapolated from a short history. This is the same bug that once hid the first crash recovery. Workers now create their per-queue and per-type series at zero on startup (`Prime`, with tests). It is a measurement problem only: the work was fair.

**2. A real slowdown on fresh workers (fixed).** Some bursts were genuinely slow: 100 to 400 jobs/s for 30 to 50 s, then fast, and in those runs the workers ended up unequal (one run: 12,967 to 18,154 jobs per worker). Postgres was at about **400% CPU while the workers sat at 2 to 3%**, so the claims themselves were expensive. The cause: `pgx` prepares statements per connection, and after five executions Postgres may adopt a **generic plan** and cache it. A fresh worker polls the empty table every second, so it adopts a plan made from empty-table statistics; in that plan the `UPDATE ... FROM picked` half is a hash join against a sequential scan of the whole `jobs` table (16.7 ms per claim instead of 0.2 ms when I forced that plan by hand). When 60,000 rows arrive the plan stays cached until autovacuum next analyzes the table, which is why the slow phase ended abruptly at a random 30 to 55 s. Long-lived workers had adopted their plan when the table was large, which is why warm runs were never slow (0 of the 9 I did).

**The causal test:** the same cold burst with `plan_cache_mode=force_custom_plan` on the workers' connections drained in 26, 31 and 31 s; without it, run straight afterwards, 65, 80 and 83 s (3 of 3 each way). The fix is that setting on every pooled connection ([internal/queue/pool.go](internal/queue/pool.go)), unless the connection string chooses one. Reproducible side by side with `scripts/perf-cold-burst.sh` (an explicit `plan_cache_mode=auto` restores the old behaviour): 4 alternating runs gave a median of **61 s before and 29 s after** (before: 21, 57, 65, 78 s; after: 23, 33, 31, 27 s).

**What I did not prove.** The slow runs did not capture the plan itself (that needs `auto_explain`); the evidence is the CPU profile, a hand-forced generic plan that reproduces the shape, and the on/off experiment. One run before the fix was fast (21 s), so it is intermittent, as expected if the phase depends on when autovacuum runs. A hypothesis I tried and rejected: that stale statistics alone (no cached plan) cause it; the claim plan is an index scan with or without `ANALYZE`. Details and the decision record: [docs/DESIGN.md section 20](docs/DESIGN.md#20-the-cached-plan-trap-found-by-investigating-uneven-burst-claims).

### Completion batching: fewer commits, more throughput once commits are the limit

![Drain throughput by worker count with completion batching off, with group commit, and with group commit plus a 5 ms linger, and Postgres commits per job](docs/images/perf-completion-batching.png)

The chart above is the problem and this is the fix: workers write their "succeeded" results in groups (**group commit**: one flusher writes whatever piled up while the previous write was in flight, no timer) with the fence still applied per row. Same backlog, 5 runs per cell. The "one commit per job" column is re-measured in this sweep, so it differs from the chart above (for example 3,997 versus 2,711 at 8 workers): compare within a sweep, never across them.



| Workers | One commit per job | Group commit | Commits per job (off to on) |
|---|---|---|---|
| 1 | 1,156 jobs/s | 1,159 | 1.01 to 0.28 |
| 2 | 2,015 | 1,869 | 0.96 to 0.30 |
| 4 | 3,234 | 3,292 | 0.91 to 0.29 |
| 8 | 3,997 | **6,054 (+51%)** | 0.84 to 0.24 |

Read it honestly: the mechanism is unambiguous (commits per job fall 3.1 to 3.6x at every worker count), but the throughput gain only shows at **8 workers**; at 1 to 4 it is within run-to-run noise (the 2-worker runs ranged from 1,763 to 3,227 with batching off). Throughput rose 1.5x while commits fell 3.5x, so commit rate was *a* limit, not the only one: row updates, WAL volume and a host shared by every container remain. My first version held results for a fixed 5 ms window and was **slower** at 1 and 2 workers (958 and 1,595 versus 1,156 and 2,015 jobs/s), because every job keeps its slot for the wait; that is the third bar, and why the shipped design has no timer. It is **opt-in** (`WORKER_COMPLETE_BATCH=true`, Helm `worker.completeBatch`) because it is neutral at small scale. Safety is covered in [DESIGN.md section 19](docs/DESIGN.md#19-completion-batching-group-commit): a mutation test shows the fence test fails if the fence is removed, the 50-worker 100,000-job test still has 0 duplicates and 0 lost with it on, container chaos with it on lost nothing (8 SIGKILLs, 12,000 of 12,000 jobs, 101 recovered), and `docker stop` mid-job still exits 0 with every job done on attempt 1.

### Wake-up notifications: idle jobs start in milliseconds, and what that costs

![Pickup latency of a job submitted to an idle fleet, idle polling load, submit throughput, and the delay of retried jobs, with polling, with LISTEN/NOTIFY, and with a 10 s fallback poll](docs/images/perf-notify-wakeups.png)

Workers used to find new work only by polling, so a job submitted to an idle fleet waited up to a poll interval. With `NOTIFY=true` on the API and scheduler and `WORKER_NOTIFY=true` on workers (Helm: `notify.enabled`), a notification wakes idle workers at once. It is **only a hint**: the worker then runs the same `SKIP LOCKED` claim, and the poll stays as the safety net, so a lost notification never loses a job. The publisher sends at most one `NOTIFY` per queue per 25 ms from its own statement, because `NOTIFY` serializes commits. Off by default.

Pickup latency of a job submitted to an idle fleet (40 jobs per row at random phases, the worker's own `pickup_ms` log field, 1 s poll):

| Workers | Polling | Notify | Notify + 10 s fallback poll |
|---|---|---|---|
| 2 | p50 377 ms, p95 635 | **p50 9 ms, p95 11** | p50 9, p95 12 |
| 8 | p50 69, p95 273 | **p50 7, p95 9** | p50 7, p95 29 |

Read it honestly:

- **The win shrinks with fleet size.** With 8 workers on independent timers someone is usually about to poll anyway (median 69 ms), so the big number is the small-fleet and tail case, not a general "40x".
- **It does not cut idle load by itself.** Empty polls per second were 1.9 vs 2.0 (2 workers) and 8.0 vs 8.0 (8 workers). Only the 10 s fallback cuts them (0.2 and 0.8), and that is where the price is:
- **Retried and scheduled jobs are not announced.** With the 10 s fallback, a retried job started up to **8.9 s late** (3 of 12 were over 7 s late; median 478 ms because other jobs' notifications also wake workers). The default fallback equals the normal poll, so enabling notifications never slows anything.
- **About 7 of 8 woken workers find nothing** at 8 workers (288 empty against 41 productive wake-ups): cheap indexed queries, visible as `worker_wakeups_total{outcome}`.
- **Submit throughput: no difference detectable, not proof of none.** Median 1,548 vs 1,500 req/s over 8 alternating pairs, p99 113 vs 114 ms, but pairs differed by -21% to +37% with no consistent sign, so a few percent could hide in the noise.

**Behind a transaction-mode PgBouncer** `LISTEN` succeeds but hints are never delivered (measured against a real PgBouncer). The listener therefore checks itself: after `LISTEN`, a second connection sends a probe and the listener reports healthy only if it arrives, so such a fleet stays on normal polling instead of trusting a connection that cannot wake it. (A first version sent the probe through the listening connection and passed falsely, because a pooler forwards a notification caused by the client's own in-flight statement; see DESIGN section 21.)

Reconnection was tested by killing the listener's backend and through a real primary failover (`make failover-verify`: after the standby was promoted both listeners reconnected within about 3.5 s and wake-ups worked again). Not proven: a real HA manager with DNS caching, and PgBouncer was tried in its two pool modes on one version only. Reproduce: `make up`, then `./scripts/perf-notify.sh` and `./scripts/perf-notify-retry.sh`. Design and failure model: [docs/DESIGN.md section 21](docs/DESIGN.md#21-wake-up-notifications-listennotify).

### Workflows: dependencies between jobs, and what they cost

`POST /workflows` takes a DAG of steps (`name`, `type`, `depends_on`, plus the usual job options). A step runs only after **all** the steps it depends on have succeeded. Steps are ordinary jobs, so leases, retries, fencing and the dead-letter queue all work unchanged; two new states carry the graph: `waiting` (held back, never claimable) and `cancelled`. A **database trigger** releases a step's dependents in the same transaction that records its success, so a crash cannot strand one, and a per-step counter plus a row lock make a join with many parents finishing at once release exactly once. A step that dies cancels everything downstream (independent branches continue), replaying it revives them, and `POST /workflows/{id}/cancel` stops what has not started. Design: [docs/DESIGN.md section 22](docs/DESIGN.md#22-workflows-dags-of-jobs).

Measured on one shared machine (5 runs, medians, `scripts/perf-workflows.sh`):

| | |
|---|---|
| Plain jobs, 8 workers | 2,290 jobs/s |
| Workflow steps (400 random 20-step DAGs), 8 workers | 1,163 steps/s, about **half** of plain jobs (0.33 to 0.55 of the same run) |
| One step to the next, steady | **7.9 ms** polling, 9.6 ms with notifications |
| The same hop with the worker's self-nudge removed | about **250 ms** (3 runs) |

Read it honestly:

- **The half-throughput figure is not decomposed.** It mixes the extra writes per step (inserted `waiting`, released to `pending`, claimed, completed, one counter update per incoming edge) with the limited parallelism of random DAGs. Both fit; neither was isolated.
- **The self-nudge, not NOTIFY, makes hops fast.** After a step succeeds the worker looks again at once, which takes a hop from about 250 ms (the next of four workers' 1 s polls) to about 8 ms. I expected notifications to matter here and they did not: the steady hop is the same with or without them (ranges overlap). They only speed the *first* step (28.0 ms per hop in total with polling against 10.6 with notifications).
- **Batching and workflows: no consistent effect** (-25% to +38% over 5 pairs; an earlier set had it lower every time, so no claim either way).
- **Plain jobs were briefly paying for this, and I measured it.** My first version locked dependents on *every* batched completion; `EXPLAIN ANALYZE` showed that statement 4.6x more expensive to execute and 10x to plan, and a statement benchmark showed it slower in 7 of 7 rounds (median +26% per job) while whole-fleet runs could not see it at all (the old code alone swung 1,092 to 2,262 jobs/s). It now runs only for batches that contain a workflow step; the plain statement is the pre-workflow one, and what remains is within the noise (about 10% resolution on this machine).
- **Tests:** 60 random DAGs (544 steps) ran exactly once, in dependency order, on 8 workers; a stress test of concurrent batches over shared dependents found a deadlock (120 aborts, now 0) and is mutation-checked.

Not proven: graphs larger than the 200-step cap, a database failover during a workflow run, and release-into-another-worker's-queue hop latency. Reproduce: `./scripts/perf-workflows.sh`.

### Webhooks: telling the outside world a job finished, without losing the message

Telling another system "this job finished" is a dual write: the new status goes to Postgres, the message goes to someone else's HTTP endpoint, and no transaction spans both. Publish after the commit and a worker that dies in between loses the event; publish before and you announce something that may roll back. The **transactional outbox** fixes this by writing the *intent* to a table in the same transaction as the change.

A job (or workflow) submitted with `"emit_events": true` gets a row in `outbox` from a **trigger, in the same transaction as its move to `succeeded`, `failed`, `dead` or `cancelled`**, whichever statement caused it (a worker, the reaper, a workflow cancel). A **relay** inside every scheduler replica delivers the rows: it claims them with `SKIP LOCKED` and a lease (a relay that dies needs no reaper; its rows just become due again), POSTs them HMAC-signed, retries with backoff, and dead-letters after 10 attempts until you redrive. Delivery is **at least once and unordered**, so receivers deduplicate on `X-Webhook-Id`. The other half: `Store.EnqueueTx` puts a job into *your* transaction, so your own row and the job commit together. Design: [docs/DESIGN.md section 23](docs/DESIGN.md#23-the-transactional-outbox-webhooks-and-enqueue-in-your-transaction); operating it: [docs/OPERATIONS.md](docs/OPERATIONS.md#webhooks-job-events-through-the-outbox).

What I checked and what it cost (one shared machine; data in `docs/perf/data/outbox-*.csv`, `./scripts/perf-outbox.sh`):

- **No event lost.** 300 jobs finish through three real workers while the receiver fails 15% of requests and then goes fully down for 0.7 s, and one relay dies holding 40 leased rows: the receiver ends up with exactly one event for each of the 300 jobs, with the right outcome and a valid signature, none dead-lettered. I broke it on purpose to check the test could notice: acknowledging a failed delivery leaves the receiver with 33 of 300; each guard (opt-in, terminal-status filter, endpoint filter, lease push, failure fence, SSRF dial check, redirect rule) fails its own test when removed.
- **Real stack, with real SIGKILLs** (`make chaos-docker`, 4,400 events, worker and scheduler containers killed, relays included): every event arrived, none missing or dead-lettered, signatures valid. The first run passed *and still found a bug*: events took a median of **62 s** to arrive because the relay's loop slept a whole poll interval whenever its delivery slots were busy (16 events/s per relay); my benchmark used a 5 ms poll and had not shown it. After the fix the median was 0.51 s (the 1 s idle poll, as designed). A third run holds each delivery for 400 ms so kills land mid-delivery: 32 events needed a second attempt and the receiver got **4,431 deliveries for 4,400 events**, which is at-least-once delivery observed, not just argued. After the acks were batched, `make smoke` and a fourth chaos run (8 kills, default concurrency 32) again delivered 4,400 of 4,400.
- **SSRF.** A webhook URL is tenant input and the relay is a trusted server that connects to it. Registration requires `https`; delivery refuses loopback, private, link-local (the cloud metadata address) and carrier-grade NAT addresses **at dial time, after DNS** (a public name can later resolve to a private address), ignores proxy environment variables and does not follow redirects. `WEBHOOK_ALLOW_PRIVATE` turns it off for local demos.
- **It is not free for plain jobs.** The trigger's condition runs on every status change even for jobs that did not opt in: a median of **+8 µs per update** on a bare in-transaction `UPDATE` (slower in 9 of 10 paired rounds, spread -37% to +130%), about 16 µs per job against roughly 1 ms for a real completion. Below what whole-fleet throughput can resolve on this machine, so I do not claim a fleet figure. My first attempt to measure it through the completion benchmark swung from 335 to 2,041 µs between rounds and showed nothing, so the number comes from a server-side loop instead.
- **Delivery throughput was limited by the connection pool, until the acks were group-committed.** With one commit per delivered event, a relay at the scheduler's pool of 5 delivered 590 events/s at 16 in flight and barely more at 64 (1,038). Batching the acks (the same group commit the workers use) gives 924, 1,809 and 2,761 events/s at 16, 32 and 64 in flight (paired back-to-back runs, 3 runs, medians), and the default delivery concurrency is now 32. With a large pool and little concurrency it gives nothing. A workload where *every* job emits events still needs more scheduler replicas or a bigger pool. Numbers and method: DESIGN section 23.
- **Not done:** no per-endpoint concurrency cap (a hung receiver holds delivery slots for up to the 10 s timeout per attempt; bounded, not eliminated), no per-job ordering, cron-created jobs do not emit events, and the relay was exercised against local test servers rather than the internet.

### Submit latency as load rises

![POST /jobs latency percentiles and achieved versus offered throughput from 100 to 500 requests per second](docs/images/perf-latency-vs-load.png)

k6 submits at a fixed arrival rate (an open model: slow responses do not reduce the offered load), 20 s per rate, with 2 workers draining concurrently. Achieved throughput equals offered throughput at every rate, and p95 stays under 17 ms, far inside the 250 ms SLO. One 20 s run per rate means p99 is noisy.

### The connection pool is a hidden ceiling, but only under load

![API p95 latency and achieved throughput with a 10-connection versus a 40-connection pool, on an idle database and under commit pressure](docs/images/perf-pool-size.png)

A request holds a connection for its whole durable commit, so a pod can do at most about *pool size / commit latency* requests per second. On an idle database the pool size does not matter (both sustain 400 req/s at 17 to 18 ms). While workers hammer the database with commits it matters enormously: p95 is **1,637 ms with 10 connections versus 146 ms with 40**, with 1,163 iterations dropped versus 117. That is why the shipped defaults are per component (API 40, worker 20, scheduler 5). The pool-40 run also shows **1.2% failed requests** at that extreme, which is the price of overload, shown rather than hidden.

### Failure: containers killed mid-run

![Jobs succeeded over time while worker and scheduler containers are SIGKILLed every few seconds; the curve stalls at about 5,900 until recovered jobs are re-queued after the 30 second lease](docs/images/perf-chaos-recovery.png)

A worker or scheduler container is `docker kill`ed every few seconds for 40 s while 6,000 jobs and a 2-second cron schedule run. Nothing is lost and no cron slot is duplicated. The flat stretch near 5,900 is the lease at work: jobs held by killed workers cannot be claimed until their 30 s lease expires, then another worker's reaper re-queues them and they finish.

The whole dashboard for that run:

![The Grafana Job Scheduler dashboard during the chaos run: queue depth, pickup latency, throughput, jobs reclaimed from expired leases rising, scheduler leadership, and the worker log lines reporting reclaimed jobs](docs/images/grafana-chaos-dashboard.png)

Two things in this screenshot are worth explaining. The **"Pickup SLO" tile is red (84.5%)**, correctly: its window is one hour and includes the 60,000-job burst tests above, in which many jobs waited longer than 30 s, which is exactly the breach the SLO exists to show. And **"Jobs reclaimed from expired leases" is rising**, matching the `reclaimed jobs with expired leases` log lines at the bottom. An earlier version of this panel was flat zero while the same log lines appeared: the counter was created at its first increment, and Prometheus cannot see the jump from "no series" to its first value, so the first crash recovery on each worker was invisible (and the `WorkerCrashesDetected` alert would have missed it). Seeing the mismatch in this screenshot found the bug; fixed counters are now created at zero on startup, with a regression test.

### What these numbers do and do not say

- **They vary between runs.** An earlier run of the same script on the same machine measured 8 workers at 1,222 jobs/s and p95 71 ms at 400 req/s; the run charted here measured 2,711 jobs/s and 12 ms. Host load on a shared machine moves tail latency by an order of magnitude, so compare runs taken under similar conditions and rerun it on your own hardware.
- **Postgres is the ceiling**, as designed: one primary, one durable commit per job. That is a deliberate tradeoff for transactional guarantees, covered in [docs/DESIGN.md](docs/DESIGN.md) and [docs/OPERATIONS.md](docs/OPERATIONS.md).
- **Pickup-latency quantiles above 30 s are not reliable.** The histogram's top finite buckets are 30, 60 and 300 s, so slower waits land in one bucket and `histogram_quantile` just interpolates inside it (a 47 s burst showed a "60 s p99"). The SLO is defined at 30 s, where the buckets are exact; use the oldest-runnable-job age for long waits.
- **A new series is under-reported for its first window.** A counter that does not exist until its first increment hides that increment from `rate()`, and a 20 s window takes 20 s to fill. Per-worker panels looked uneven for 14 s in a burst where the logs showed perfectly even work. Workers now create their series at zero on startup; for anything else, read the first window with care.
- **Prometheus is blind during a crash storm.** A container that lives less than one scrape interval is never scraped, so worker-side counters under-report while containers are killed every few seconds. The app targets are scraped every 5 s here, the burst test is kill-free, and the chaos chart is drawn from the database, which does not have this problem.
- **No-op jobs** isolate the queue's own cost. Everything is single-machine and single-database.

Reproduce: `make up`, then `./scripts/perf-collect.sh` (about 15 minutes, needs k6), `~/sdk/venv/bin/python scripts/perf-charts.py`, and for the screenshots start the renderer (`docker compose -f deploy/docker/docker-compose.yml --profile render up -d renderer`) and run `scripts/grafana-screenshots.sh` ([details](docs/perf/README.md)).

## Tests

```bash
make test         # everything with -race, including 50 workers x 100,000 jobs
make test-short   # smaller scale, for quick iteration
```

Integration tests need Postgres: set `TEST_DATABASE_URL` (admin connection string) or have Docker running (the suite starts a `postgres:16` container with testcontainers-go and skips cleanly if neither exists). Packages: unit tests for the state machine, backoff, cron planning (DST, misfire policies), config; integration tests for the store, worker, API, scheduler and election; the 100k-job scale test; an in-process crash test; trace and log assertions; a Helm render test.

## Observability

- **Metrics** (`/metrics` on every component): queue depth by status, oldest ready job age, pickup latency histogram, handler duration by outcome, retries, DLQ size, reaped (crash-recovered) jobs, scheduler leadership and cron fires, API request rate and latency.
- **Logs**: JSON via `log/slog` with `job_id`, `tenant_id`, `worker_id`, `trace_id` on every job line.
- **Traces**: one trace follows `POST /jobs → enqueue → claim → execute → complete`, even though the API and worker share no memory (the W3C `traceparent` is stored in the job row).
- **Dashboards as code**: [deploy/grafana](deploy/grafana) (generated by `gen_dashboard.py`, provisioned read-only). **Alerts**: [deploy/prometheus/alerts.yml](deploy/prometheus/alerts.yml), each linked to a [runbook](docs/runbooks/). **SLOs** with multi-window burn-rate alerting: [docs/SLO.md](docs/SLO.md).

## Deploying to Kubernetes

The Helm chart ([deploy/helm/jobscheduler](deploy/helm/jobscheduler)) provides: non-root distroless pods with read-only root filesystems and dropped capabilities; liveness probes that never touch the database and readiness probes that do; resource requests and limits; PodDisruptionBudgets; topology spread; a **`terminationGracePeriodSeconds` derived from the max job timeout** so a deploy never SIGKILLs a worker mid-drain; default-deny **NetworkPolicies**; the **migration as a Helm hook Job**; an **HPA** for the API; and **KEDA** autoscaling for workers on runnable backlog.

```bash
# kind demo with an in-cluster demo Postgres (never use that in production)
helm install js deploy/helm/jobscheduler --namespace jobs --create-namespace \
  --set postgresql.enabled=true --set image.tag=<tag>      # images default to ghcr.io/tobi6903/distributed-jobschedular
```

GitOps with Argo CD: [deploy/argocd](deploy/argocd). CI builds and scans images and commits the new tag to `values-prod.yaml`; Argo CD syncs it; rollback is `git revert`.

### The Tenant operator: tenants as Kubernetes resources

A tenant here is rows (an API key's hash, per-queue limits), and creating one meant someone running `jobctl` against the production database and pasting a key somewhere. The **operator** (`operator/`, its own Go module; `operator.enabled=true` in the chart) makes it a resource:

```yaml
apiVersion: jobscheduler.dev/v1alpha1
kind: Tenant
metadata: {name: acme}
spec:
  limits:
    - {queue: default, maxRunning: 4, ratePerSecond: 500m}
    - {queue: email, maxBacklog: 100}
```

Applying it creates a Secret `acme-api-key`, registers that key, and writes the limit rules; editing the spec edits the rules, deleting the Secret **rotates** the key (the new key is registered before the old one is revoked; with `rotationGracePeriod` the old one keeps working for that long, counted from when its replacement was registered), and deleting the Tenant revokes the keys, removes the rules and the Secret (`deletionPolicy: Retain` keeps them). The design point is the ordering: the database stores only a hash, so the Secret is written *before* the registration, and a crash or a database outage between the two is repaired by the next pass with the **same** key. Design, decisions and what is not done: [docs/DESIGN.md section 24](docs/DESIGN.md#24-the-tenant-operator-a-kubernetes-controller); when a Tenant is not `Ready`: [docs/runbooks/tenant-operator.md](docs/runbooks/tenant-operator.md).

What I checked (`make operator-verify`, data in `docs/perf/data/operator-verify.txt`): on a kind cluster, against the real API and database, **95 checks passed, 0 failed**. A Tenant becomes a key the API accepts (`201`, job under the right tenant) and a made-up key gets `401`; the CRD itself rejects five kinds of bad spec; drift in a limit, and a rule added by hand, are repaired within the resync; after rotation the old key returns `401`; two Tenants cannot share a tenant id; a Secret the Tenant did not create is never used or overwritten; a key revoked by hand is not revived; a leader killed with SIGKILL is replaced (a new Tenant was ready after 17 to 21 s over four runs, the Lease expiring); a Tenant deleted while the operator is **scaled to zero** waits on its finalizer and is cleaned up when the operator returns; and a **database outage in the middle of provisioning** ends with the *same* key registered and working, exactly one key. I broke it on purpose: an operator image that skips the revocation of the superseded key and the cleanup on delete makes the same script fail in exactly those sections (6 failed checks). My first failover check was wrong and passed anyway: `kubectl delete pod --force` leaves the container running for a moment, long enough to reconcile (ready after 1 s), so it now kills the container and asserts the Lease holder changed.

Not done: webhook endpoints are not managed by the operator, there is no admission webhook (a tenant id conflict is reported after the fact, not refused), only `v1alpha1`, no `envtest` layer, one kind cluster (the final run had KEDA, the API autoscaler and default-deny NetworkPolicies on), never a managed cloud cluster.

## CI/CD

[`.github/workflows/ci.yml`](.github/workflows/ci.yml): gofmt, vet, golangci-lint, `go mod tidy` check → full `-race` test suite against Postgres → Helm lint, kubeconform, promtool, amtool, hadolint, compose validation → build the five images (the four binaries and the operator), **Trivy-scan before pushing**, push to GHCR with provenance and SBOM → commit the new tag for Argo CD. Nightly [chaos](.github/workflows/chaos.yml) and on-demand [k6 load test](.github/workflows/perf.yml) workflows.

## Repository layout

```
cmd/{api,worker,scheduler,jobctl}      thin main(): config, wiring, signals
internal/job                            domain: Job, status state machine, backoff (no I/O)
internal/queue                          Postgres store: claim, heartbeat, fenced complete/fail, reaper, API keys
internal/worker                         poll loop, handler registry, heartbeats, shutdown
internal/scheduler                      cron parsing + misfire planning, fire transaction, leader election
internal/api                            HTTP handlers, auth, validation
internal/outbox                         webhook endpoints, the relay that delivers job events (transactional outbox), signing, SSRF guard
operator/                               the Tenant operator: its own Go module (CRD types, controller, provisioner, main)
internal/{metrics,telemetry,config,migrate,handlers,testdb}
migrations/                             versioned SQL, each with a tested down migration
deploy/{docker,helm,argocd,prometheus,alertmanager,grafana,loki,promtail,tempo}
test/{integration,chaos,load,helm}
docs/                                   DESIGN.md, OPERATIONS.md, SLO.md, runbooks/
```

## Documentation

- [docs/FROM_SCRATCH.md](docs/FROM_SCRATCH.md): **new to this?** the whole project explained from zero, no background assumed
- [docs/GUIDE.md](docs/GUIDE.md): the next level down: the system explained from first principles, a code tour, failure walkthroughs, interview Q&A and a demo script
- [docs/DESIGN.md](docs/DESIGN.md): architecture, state machine, schema, the exact claim query, failure modes, tradeoffs
- [docs/OPERATIONS.md](docs/OPERATIONS.md): configuration, sizing, scaling limits, **what breaks first**, day-2 operations
- [docs/SLO.md](docs/SLO.md) and [docs/runbooks/](docs/runbooks/)
- [CLAUDE.md](CLAUDE.md): conventions used while building this

## Verification status

Everything below was executed, on Linux with Docker 29, a 3-node kind cluster (Kubernetes 1.37), Go 1.26 and Postgres 16.

| Verified by running it | Not verified |
|---|---|
| **The full test suite (426 tests: 401 in the main module and 25 in the operator's, 0 failed, 0 skipped) through testcontainers with `-race`**, run against ONE shared Postgres as CI does, including 50 workers x 100k jobs | |
| **The four images and the operator image**: BuildKit build, non-root, no shell, 13 to 35 MB, **Trivy: 0 fixable HIGH/CRITICAL** (the operator image scanned the same way, fresh vulnerability DB, in both the OS layer and the Go binary) | A managed cloud Kubernetes, a real ingress controller, an external database and real secret management (the kind cluster uses an in-cluster demo Postgres) |
| **The full Compose stack**: `make smoke` passes (retry, cron, Prometheus scrapes all replicas, one scheduler leads, one trace spans the API and worker containers in Tempo); all 25 rules healthy; all 28 dashboard panels' queries run; JSON logs reach Loki | Grafana against a real Kubernetes cluster (dashboards and screenshots come from the Compose stack) |
| **Graceful `docker stop`** mid-job (exit 0, jobs finish on attempt 1); **container chaos** (`make chaos-docker`, 11 to 14 SIGKILLs: 0 jobs lost, 0 cron duplicates, 0 gaps) | |
| **Kubernetes** (`make k8s-verify`, run on a fresh install): **KEDA scales workers 2 -> 8 on queue depth** and back down (8 -> 6 -> 4 -> 2); **container crashes lose nothing** (9 to 13 kills, jobs recovered, cron exact); **a rolling deploy lets in-flight jobs finish**; a job longer than the grace is **released, not lost**; **node drain** respects the PodDisruptionBudgets with the API always up and no work lost; **NetworkPolicies** block other namespaces and still allow the app to open new database connections | |
| **Argo CD rolls out the published GHCR images** (`PUBLISHED=1 make argocd-verify`): the chart, with the registry and the sha tag that the `promote` bot committed to `main`, deployed through Argo CD core on kind. Every app container (api, worker, scheduler, jobctl) ran the `ghcr.io/...:sha-...` image and was pulled by digest, none a local build; Synced and Healthy, a hand edit and a deleted Service healed, a commit rolled out and `git revert` rolled it back. Limits: the git repo is served inside the cluster (not GitHub over HTTPS), the rolled-out commit changed a value, not the image tag, and the base images were already public so no pull secret was exercised | |
| **LISTEN/NOTIFY wake-ups on the real stack** (`NOTIFY=true make up`): `make smoke` passes, and `make chaos-docker` with 11 SIGKILLs of workers (each holding a `LISTEN` connection) and schedulers finished with 4,000 of 4,000 jobs succeeded, 0 lost, 0 cron duplicates, 0 gaps; restarted workers re-attached their listeners | |
| **A real Postgres primary failover under load** (`make failover-verify`): primary SIGKILLed, streaming standby promoted, proxy repointed, jobs submitted throughout. Submits were down 3.4 to 3.6 s; 0 acknowledged jobs absent on the new primary and all of them succeeded (3 runs); both `LISTEN` sessions reconnected 3.4 to 3.7 s after the repoint; jobs submitted after recovery were picked up in 8 to 9 ms (p50) against a 30 s fallback poll. Limits: one machine, a proxy flip rather than a real HA manager, asynchronous replication with no lag at this load (not a guarantee), no planned switchover or split-brain | |
| **The Tenant operator on a kind cluster** (`make operator-verify`): 95 checks against the real API and database, 0 failed: CRD admission, a Tenant becoming a working key (`201`) and limits, drift repair, rotation (old key `401`; with a grace period the old key keeps working and is revoked 41 s after its replacement for a 40 s window, measured from the database's own timestamps), conflicts, a foreign Secret refused, a hand-revoked key not revived, `Retain`, a leader SIGKILLed (standby provisioned a new Tenant in 17 to 21 s over four runs), a delete while the operator was scaled to zero (finalizer, then cleanup), a database outage in the middle of provisioning (the same key registered afterwards). The same script run against an operator mutated to skip key revocation and delete cleanup fails in exactly those sections (and one that ignores the grace period fails exactly the five grace checks). That run had KEDA, the API autoscaler and default-deny NetworkPolicies (with the operator's egress to the API server) all on, after `k8s-verify.sh` had passed on the same cluster. Limits: one kind cluster with an in-cluster demo Postgres, no managed cloud cluster | |
| **Webhooks (outbox) on the real stack**: `make smoke` delivers 3 signed events to the bundled sink (and fails with the relay off); `make chaos-docker` with 4,400 events and 8 to 9 SIGKILLs of workers and schedulers: all delivered, none missing or dead; with a slow receiver 32 events were redelivered after a relay died (4,431 deliveries for 4,400 events). Found on the way: a relay loop that capped delivery at 16 events/s per relay (median delay 62 s), fixed. Limits: one machine, a local receiver, no database failover during delivery | |
| **Workflows on the real stack**: `make smoke` runs a diamond over HTTP in dependency order; `make chaos-docker` with 100 four-step workflows while SIGKILLing workers and schedulers (9 kills): 100 of 100 workflows succeeded, 28 steps were interrupted mid-run and recovered, none stranded. Migration 8 applied to an existing database that held data. Limits: one machine, no workflow run across a database failover | |
| **The API HPA scales out under load** (`make hpa-verify`): in-cluster load through the Service took CPU to 286 to 503% of request against a 70% target, the HPA went 2 -> 4 replicas (its configured maximum) and all four pods then ran at 319 to 391m, so the new replicas do take traffic. Scale-down is not waited for (5 minute stabilization window) | |
| **GitOps** (`make argocd-verify`): Argo CD deploys the chart from git (my real `AppProject` whitelist and `Application`), **heals manual drift**, **rolls out a commit** and **rolls back on `git revert`** | |
| k6 against the containerized stack at 300 jobs/s: submit p95 20 ms, p99 111 ms, 0 failures | |
| `golangci-lint` v2, `helm lint`, `kubeconform`, `promtool check` and **16 `promtool test rules` test cases**, `amtool`, `hadolint`, `actionlint` (`make validate`) | |

**On GitHub Actions (first real run of the workflows):** `test` (315 tests, `-race`), `lint` (`golangci-lint` v2), `chart` (`helm lint`, `kubeconform`, `promtool`, `amtool`, `hadolint`, compose validation) and `smoke` (the Compose stack with its chaos run) **passed**, and the **Kubernetes workflow passed end to end** (kind, KEDA, the full `k8s-verify` suite including crash chaos, rolling-deploy drain, node drain and NetworkPolicy, then the Argo CD GitOps check). The four `images` jobs failed at the Trivy step. Cause: the action ignores the severity filter for SARIF output unless `limit-severities-for-sarif` is set, so harmless `UNKNOWN`-severity Debian advisories (`tzdata`, `ca-certificates` in the base image) failed a gate meant for fixable HIGH/CRITICAL findings, and the findings were hidden inside the SARIF file. The step is now a non-failing full report to code scanning plus a gate that prints its findings. **After the fix the whole pipeline passed on `main`**: all four `images` jobs (Trivy gate, then push), and `promote`, which committed `deploy: image tag sha-0c5a8cf9e601 [skip ci]` to `values-prod.yaml`. The four images are public in GHCR (`ghcr.io/tobi6903/distributed-jobschedular/{api,worker,scheduler,jobctl}`); I pulled the published images and ran them (non-root, readable startup error, labels carrying the repo and commit) and re-scanned the published worker image with a fresh database (gate passes).

`make validate` runs the checks that need no container runtime; `make smoke` / `make chaos-docker` run against `make up`; `make kind-up`, `make k8s-verify` and `make argocd-verify` run against kind ([deploy/kind/README.md](deploy/kind/README.md)).

Prerequisites for the Docker path: Docker with the **buildx** plugin (the Dockerfile uses BuildKit) and your user in the `docker` group.

The Grafana screenshots and performance charts in [Performance](#performance) are real (rendered from the running stack with the Grafana image renderer); regenerate them with `scripts/perf-collect.sh`, `scripts/perf-charts.py` and `scripts/grafana-screenshots.sh`.
