# test/failover

Checks the queue across a **real Postgres primary failover**. Run it with `make failover-verify` (about 1.5 minutes, needs only Docker and Go); [scripts/failover-verify.sh](../../scripts/failover-verify.sh) builds the two databases and performs the failover, and [main.go](main.go) is the application side.

## What happens

1. The script starts a Postgres 16 primary and a streaming-replica standby in Docker.
2. `main.go` creates a database and runs the migrations on the primary, waits until the standby has them, and starts a TCP proxy that stands in for the virtual IP, DNS name or proxy that moves in production.
3. Behind the proxy it runs the **real** `Notifier`, two `Listener`s and two workers, and submits one job every 100 ms for 45 s. Workers have a deliberately long 30 s fallback poll, so only a hint or a reconnect catch-up can explain a fast pickup.
4. After 8 s the script SIGKILLs the primary, waits 2 s, promotes the standby (`pg_ctl promote`) and writes the new address to a file; the proxy repoints and drops its open connections.
5. When submitting stops, the program waits for every acknowledged job to finish on the new primary and prints a report.

## What it checks (exit 1 on failure)

- the failover really interrupted submits and they resumed
- every acknowledged job that survived into the new primary reached `succeeded` (nothing stuck)
- every listener went unhealthy and is healthy again
- after recovery, jobs are picked up by notification (p50 under 500 ms against the 30 s poll)

It **reports without failing** the acknowledged jobs that are absent from the promoted standby: asynchronous replication can lose the last commits, which is a property of the database setup, not of the queue. It also reports jobs that ran more than once (at-least-once).

`FAILOVER_ARGS=-no-notify ./scripts/failover-verify.sh` is a deliberate break (hints are not published); the notification check must then fail. Listener health is read before the workers are stopped, because stopping them makes every listener report unhealthy.

Measured results and the limits of this test (one machine, a proxy flip rather than an HA manager, asynchronous replication without lag at this load) are in [docs/DESIGN.md section 21](../../docs/DESIGN.md#21-wake-up-notifications-listennotify).
