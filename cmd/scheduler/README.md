# cmd/scheduler

The cron process. Run **2 or more replicas**: one is elected leader and fires due schedules, the others are hot standbys. Behaviour lives in [internal/scheduler](../../internal/scheduler/README.md).

## Run

```bash
DATABASE_URL=postgres://... ./bin/scheduler    # point it at Postgres directly, not a transaction-mode pooler
```

| Variable | Default | |
|---|---|---|
| `SCHEDULER_TICK` | 1s | how often the leader looks for due schedules |
| `SCHEDULER_ELECTION_RETRY` | 5s | how often a standby retries (about the worst-case cron failover time) |
| `SCHEDULER_MISFIRE_GRACE` | 1m | how stale a slot may be and still fire under the `skip` policy |
| `NOTIFY` / `NOTIFY_WINDOW` | false / 25ms | wake idle workers when a cron fire creates jobs (see [Wake-up notifications](../../docs/OPERATIONS.md#wake-up-notifications)) |
| `OUTBOX_RELAY` | true | run the webhook relay in this replica (any number of replicas is safe; see [Webhooks](../../docs/OPERATIONS.md#webhooks-job-events-through-the-outbox)) |
| `OUTBOX_CONCURRENCY` / `OUTBOX_TIMEOUT` | 32 / 10s | deliveries in flight per replica / per-request timeout |
| `OUTBOX_MAX_ATTEMPTS` | 10 | then the event is dead-lettered |
| `OUTBOX_BACKOFF_BASE` / `OUTBOX_BACKOFF_CAP` | 10s / 1h | retry delay: exponential, jittered |
| `OUTBOX_POLL` / `OUTBOX_BATCH` | 1s / 50 | idle poll (the delivery latency floor) / rows claimed per poll |
| `RETENTION` | 7d | delivered and dead events are deleted after this |
| `WEBHOOK_ALLOW_PRIVATE` | false | development only: lets deliveries reach private and loopback addresses (SSRF guard off) |
| `METRICS_ADDR` | `:9101` | `/metrics` and `/healthz` |
| `DB_MAX_CONNS` | 10 (Compose/Helm: 5) | plus one dedicated connection for the election |

## Notes

- The election opens its **own** session from `DATABASE_URL`: an advisory lock belongs to a session, so it cannot come from the pool.
- The **outbox relay** (webhook delivery) runs in every replica, not only the leader: `SKIP LOCKED` gives each its own rows. Its backlog gauges, like the queue gauges, come from the leader only.
- The queue-depth gauges (`queue_depth`, `oldest_ready_job_age_seconds`, `dlq_size`) are exported **only by the leader**, so Prometheus sees one series per queue rather than one per replica.
- Safety does not depend on the election. See the package README for the row-lock and idempotent-key guarantees.
