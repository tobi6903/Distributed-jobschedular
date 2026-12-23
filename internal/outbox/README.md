# internal/outbox

Delivers **job lifecycle events to tenant webhooks**, using the transactional outbox pattern. Design, failure model and measurements: [docs/DESIGN.md section 23](../../docs/DESIGN.md#23-the-transactional-outbox-webhooks-and-enqueue-in-your-transaction). Operating it: [docs/OPERATIONS.md](../../docs/OPERATIONS.md#webhooks-job-events-through-the-outbox) and [the runbook](../../docs/runbooks/webhook-delivery.md).

## Files

| File | Contents |
|---|---|
| [endpoints.go](endpoints.go) | `Store`: register, list, enable/disable and delete webhook endpoints (the secret is returned once, at creation), list deliveries, `Redrive` dead ones, `Depth` for metrics; `ValidateURL` |
| [acker.go](acker.go) | `acker`: group commit of the "delivered" writes (one flusher goroutine, no timer, a batch is whatever accumulated during the previous write); `Config.SingleAcks` turns it off for the benchmark baseline |
| [relay.go](relay.go) | `Relay`: claims due rows with one short statement (the claim pushes `next_attempt_at` out by a lease, so a crashed relay needs no reaper), POSTs them, records the result; the SSRF-safe HTTP client (`checkAddr` runs at dial time); retention sweep |
| [sign.go](sign.go) | `Sign` / `Verify` for `X-Webhook-Signature` (`t=<unix>,v1=<HMAC-SHA256(secret, "t.body")>`): the reference implementation for receivers |
| [acker_internal_test.go](acker_internal_test.go) | the acker coalesces what arrives during a write (the write is held open with a row lock), a lone ack is written at once, a stopped acker writes directly, a batch error reaches every waiter, an already-delivered row is left alone |
| [outbox_test.go](outbox_test.go) | trigger behaviour per terminal path, fan-out and filters, rollback atomicity, `EnqueueTx`, relay retry / dead-letter / redrive / lease / fencing / concurrency, SSRF, signatures, retention |

## The two halves

**Writing:** migration 000009 adds `jobs.emit_events`, `webhook_endpoints`, `outbox` and the trigger `jobs_emit_event`, which inserts one outbox row per matching endpoint in the **same transaction** as the job's move to `succeeded`, `failed`, `dead` or `cancelled`. Whichever statement moved the job (complete, batched complete, fail, the reaper, a workflow cancel) carries its event with it. Only jobs submitted with `emit_events` run the function.

**Delivering:** `Relay` (run by the scheduler binary, every replica) claims due rows with `FOR UPDATE SKIP LOCKED`, delivers up to `Concurrency` at a time and records each result. Success is `2xx`; anything else is retried with jittered exponential backoff until `MaxAttempts`, then the row is `dead` until a redrive. Delivery is **at least once**: consumers deduplicate on `X-Webhook-Id`.

## Rules the code keeps

- A failed attempt is **fenced** on `(id, attempts, status='pending')`, so a stale relay cannot reschedule or dead-letter a row a newer attempt owns. A success is not fenced on `attempts`: it happened, and recording it is always right.
- `attempts` is incremented at **claim** time, so a receiver that hangs the relay still spends an attempt each time.
- A lease shorter than the HTTP timeout would let two relays deliver one row concurrently, so `NewRelay` raises it.
- Successful deliveries are acknowledged in **batches** (`acker.go`): a delivery goroutine waits for its batch to commit before it frees its slot. At the scheduler's pool of 5 connections that is worth 1.6x to 2.7x (DESIGN section 23); a failed delivery is still written alone, fenced per row.
- In-flight deliveries use a context detached from shutdown, so a SIGTERM lets them finish and record their result instead of turning a success into a redelivery.
- The relay only claims as many rows as it has free delivery slots, so a claimed row starts at once and its lease cannot run out while it waits.
