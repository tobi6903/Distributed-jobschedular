# Webhook delivery lagging or dead-lettering

**Alerts:** `OutboxRelayLagging`, `WebhookEventsDeadLettered`

## What it means
Jobs that were submitted with `emit_events` write an event row to the `outbox` table in the same transaction as their final status change. The relay (a goroutine in every scheduler replica) claims due rows and POSTs them to the tenant's webhook, retrying with backoff.

- **`OutboxRelayLagging`**: the longest-waiting *due* event has waited over 2 minutes. Events that are waiting out a retry backoff are not due, so a broken tenant endpoint does not cause this. Something is wrong with the relay itself: no scheduler replica is running it, the database is slow, or deliveries are slower than events arrive.
- **`WebhookEventsDeadLettered`**: at least one event used all `OUTBOX_MAX_ATTEMPTS` (default 10, roughly 45 to 85 minutes of retrying, the backoff being jittered) and was dead-lettered. Nothing is lost: the row stays (until retention, default 7 days) and can be redriven. This is usually one tenant's receiver being down, which is theirs to fix.

## First checks
```sql
-- Backlog by status, and relay lag
SELECT status, count(*), min(created_at) AS oldest FROM outbox GROUP BY 1;
SELECT count(*) AS due_now, now() - min(next_attempt_at) AS oldest_due
FROM outbox WHERE status = 'pending' AND next_attempt_at <= now();

-- Which endpoints are failing, and why
SELECT e.tenant_id, e.url, o.status, count(*), left(max(o.last_error), 100) AS last_error
FROM outbox o JOIN webhook_endpoints e ON e.id = o.endpoint_id
WHERE o.status IN ('pending', 'dead') AND o.attempts > 0
GROUP BY 1,2,3 ORDER BY 4 DESC LIMIT 20;
```
Metrics: `jobscheduler_outbox_deliveries_total{result=ok|retry|dead|superseded}`, `jobscheduler_outbox_delivery_duration_seconds`, `jobscheduler_outbox_events{status}`.

## Diagnose: lagging
- **No scheduler pods** (`NoSchedulerLeader` also firing, or `kubectl get pods`): the relay runs inside the scheduler binary. Restore it.
- **Relay disabled**: `OUTBOX_RELAY=false` on every replica. Check the env and the startup log line `outbox relay enabled`.
- **Deliveries are slow, not failing**: look at `outbox_delivery_duration_seconds`. A receiver that hangs holds one of the relay's `OUTBOX_CONCURRENCY` (default 32) slots for up to `OUTBOX_TIMEOUT` (10s) per attempt, so a few hung endpoints with deep backlogs can slow everyone down. Find them with the second query above and have the tenant fix them, or disable delivery by deleting the endpoint (`DELETE /webhooks/{id}`; its queued events go with it).
- **Database slow**: see [database-down.md](database-down.md) and [queue-backlog.md](queue-backlog.md); the relay's claim is one short statement per poll.

## Diagnose: dead-lettered
`GET /webhooks/{id}/deliveries?status=dead` shows `last_error` per event, for example `endpoint answered HTTP 503`, `post failed: context deadline exceeded` (receiver too slow), `connection refused`, or `address ... is not allowed` (the URL resolves to a private, loopback or link-local address: refused by design, see DESIGN section 23).

## Mitigate: redrive after the receiver is fixed
`POST /webhooks/{id}/redrive` moves every dead event of that endpoint back to pending with a fresh attempt budget. Redrive in steps if the receiver is fragile. Events are delivered **at least once** and **unordered**: receivers must deduplicate on the `X-Webhook-Id` header (the event id).

## Follow up
If an endpoint is gone for good, delete it. Check the tenant's receiver verifies `X-Webhook-Signature` and answers 2xx quickly (do the work asynchronously).
