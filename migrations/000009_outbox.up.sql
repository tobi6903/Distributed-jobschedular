-- Transactional outbox: job lifecycle events, delivered to tenant webhooks. See docs/DESIGN.md section 23.
--
-- The point of an outbox: "the job finished" and "tell the outside world it finished" must commit together or
-- not at all. Publishing from the worker after the commit loses the event when the worker dies in between;
-- publishing before it announces something that may roll back. Here the event row is written by a trigger in the
-- SAME transaction as the status change, so whichever statement moved the job (Complete, the batched complete,
-- Fail, the reaper, a workflow cancel) carries its event with it. A separate relay delivers rows at least once.

-- Opt-in per job. A constant default is metadata-only in Postgres 11+ (no table rewrite), and the trigger's WHEN
-- clause below means jobs that did not opt in never run the function: plain jobs pay a boolean test.
ALTER TABLE jobs ADD COLUMN emit_events boolean NOT NULL DEFAULT false;

CREATE TABLE webhook_endpoints (
    id         uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id  text        NOT NULL,
    url        text        NOT NULL,
    -- HMAC key for the X-Webhook-Signature header. It must be readable to sign, so it cannot be hashed like an API key.
    secret     text        NOT NULL,
    -- Event types this endpoint wants (job.succeeded, job.failed, job.dead, job.cancelled). Empty means all.
    events     text[]      NOT NULL DEFAULT '{}',
    enabled    boolean     NOT NULL DEFAULT true,
    created_at timestamptz NOT NULL DEFAULT now()
);
-- The trigger looks endpoints up by tenant on every emitting job's terminal transition.
CREATE INDEX webhook_endpoints_tenant_idx ON webhook_endpoints (tenant_id) WHERE enabled;

-- One row per (event, endpoint): each delivery retries and dead-letters on its own, so one slow or broken endpoint
-- never holds back another.
CREATE TABLE outbox (
    id              bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    -- Stable across redeliveries: the consumer's deduplication key (delivery is at least once).
    event_id        uuid        NOT NULL DEFAULT gen_random_uuid(),
    endpoint_id     uuid        NOT NULL REFERENCES webhook_endpoints (id) ON DELETE CASCADE,
    tenant_id       text        NOT NULL,
    event_type      text        NOT NULL,
    job_id          uuid        NOT NULL,   -- no FK: the event may outlive the job (retention deletes jobs)
    payload         jsonb       NOT NULL,
    status          text        NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'delivered', 'dead')),
    attempts        integer     NOT NULL DEFAULT 0,
    -- When the row may next be claimed. Claiming pushes it forward by the lease, so a relay that dies mid-delivery
    -- needs no reaper: the row simply becomes due again and is redelivered.
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    last_error      text,
    created_at      timestamptz NOT NULL DEFAULT now(),
    finished_at     timestamptz
);
-- Relay hot path: due pending rows only, so the index stays small however many delivered rows exist.
CREATE INDEX outbox_due_idx ON outbox (next_attempt_at) WHERE status = 'pending';
-- Retention sweep.
CREATE INDEX outbox_finished_idx ON outbox (finished_at) WHERE status IN ('delivered', 'dead');
-- Listing one endpoint's deliveries (debugging, redrive).
CREATE INDEX outbox_endpoint_idx ON outbox (endpoint_id, id DESC);

CREATE FUNCTION jobs_emit_event() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    ev text := 'job.' || NEW.status;
    -- One id per event, shared by every endpoint's row: it is also what the consumer deduplicates on.
    evid uuid := gen_random_uuid();
BEGIN
    -- INSERT .. SELECT: no matching endpoint means no row (nobody subscribed, nothing to deliver). The payload
    -- carries identifiers and outcome, never the job's own payload (it may be large or sensitive).
    INSERT INTO outbox (event_id, endpoint_id, tenant_id, event_type, job_id, payload)
    SELECT evid, e.id, NEW.tenant_id, ev, NEW.id,
           jsonb_build_object(
               'id', evid,
               'type', ev,
               'created_at', now(),
               'data', jsonb_build_object(
                   'job_id', NEW.id, 'queue', NEW.queue, 'job_type', NEW.type, 'status', NEW.status,
                   'attempts', NEW.attempts, 'last_error', NEW.last_error,
                   'workflow_id', NEW.workflow_id, 'step', NEW.step, 'finished_at', NEW.finished_at))
    FROM webhook_endpoints e
    WHERE e.tenant_id = NEW.tenant_id AND e.enabled AND (e.events = '{}' OR ev = ANY (e.events));
    RETURN NULL;
END
$$;

-- AFTER UPDATE OF status: heartbeats (locked_until only) never fire it. WHEN: only jobs that opted in, and only
-- when they land in a terminal state (a retry is not an event: the job is not finished).
CREATE TRIGGER jobs_emit_event AFTER UPDATE OF status ON jobs
    FOR EACH ROW
    WHEN (NEW.emit_events AND NEW.status IN ('succeeded', 'failed', 'dead', 'cancelled')
          AND NEW.status IS DISTINCT FROM OLD.status)
    EXECUTE FUNCTION jobs_emit_event();
