-- Workflows (DAGs of jobs). A workflow is a set of jobs that share workflow_id; its edges live in job_deps.
-- See docs/DESIGN.md section 22.
--
--   waiting    a step whose parents have not all succeeded; never claimable (the claim index only covers
--              pending/retrying, so waiting rows cost the hot path nothing)
--   cancelled  terminal: a step that will never run because an upstream step failed or the workflow was cancelled
--
-- pending_deps is the number of parents that have not yet succeeded. It is only meaningful while a step is waiting.

-- The status CHECK is widened with NOT VALID then VALIDATE: the first takes a brief lock without scanning the
-- table, the second scans it under a lock that does not block reads or writes.
ALTER TABLE jobs DROP CONSTRAINT jobs_status_check;
ALTER TABLE jobs ADD CONSTRAINT jobs_status_check CHECK (status IN
    ('waiting','pending','running','succeeded','failed','retrying','dead','cancelled')) NOT VALID;
ALTER TABLE jobs VALIDATE CONSTRAINT jobs_status_check;

ALTER TABLE jobs ADD COLUMN workflow_id  uuid;
ALTER TABLE jobs ADD COLUMN step         text;
ALTER TABLE jobs ADD COLUMN pending_deps integer NOT NULL DEFAULT 0;

-- A step name is unique inside its workflow (the API refers to steps by name).
CREATE UNIQUE INDEX jobs_workflow_step_uq ON jobs (workflow_id, step) WHERE workflow_id IS NOT NULL;

-- Retention must also remove cancelled rows.
DROP INDEX jobs_finished_idx;
CREATE INDEX jobs_finished_idx ON jobs (finished_at) WHERE status IN ('succeeded', 'failed', 'dead', 'cancelled');

CREATE TABLE job_deps (
    parent_id uuid NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    child_id  uuid NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    PRIMARY KEY (parent_id, child_id),
    CHECK (parent_id <> child_id)
);
CREATE INDEX job_deps_child_idx ON job_deps (child_id);

-- One place for every workflow state change, so it holds whichever statement moved the step (Complete, the batched
-- complete, Fail, the reaper, Replay) and is atomic with it: if the transaction commits, the dependents were
-- released or cancelled in the same commit, so a crash can never strand a child.
--
-- Concurrency: two parents of one child finishing at the same moment both decrement the child's counter. The row
-- lock serializes them and READ COMMITTED re-reads the latest counter, so exactly one of them takes it to zero and
-- flips the child to pending. Dependents are locked in id order (FOR UPDATE ... ORDER BY id) so two transactions
-- touching overlapping children take their locks in the same order. A deadlock between batches that complete
-- several parents each is still possible in theory; Postgres aborts one, the statement fails as a whole, and the
-- worker's write retry runs it again.
CREATE FUNCTION jobs_workflow_transition() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.status = 'succeeded' THEN
        -- Release: take one off every waiting child's counter; at zero it becomes runnable now. run_at is reset so
        -- the time spent waiting for parents is not counted as pickup latency.
        PERFORM 1 FROM jobs c WHERE c.id IN (SELECT child_id FROM job_deps WHERE parent_id = NEW.id)
            ORDER BY c.id FOR UPDATE;
        UPDATE jobs c SET
            pending_deps = c.pending_deps - 1,
            status       = CASE WHEN c.pending_deps - 1 <= 0 THEN 'pending' ELSE c.status END,
            run_at       = CASE WHEN c.pending_deps - 1 <= 0 THEN now() ELSE c.run_at END,
            updated_at   = now()
        WHERE c.id IN (SELECT child_id FROM job_deps WHERE parent_id = NEW.id) AND c.status = 'waiting';

    ELSIF NEW.status IN ('failed', 'dead') THEN
        -- Fail fast: nothing downstream of a step that gave up can ever run, so cancel all of it now instead of
        -- leaving it waiting forever. Only waiting steps are touched: a step is only ever released once ALL its
        -- parents succeeded, so every descendant of a failed step is still waiting.
        PERFORM 1 FROM jobs c WHERE c.id IN (
                WITH RECURSIVE d(id) AS (
                    SELECT child_id FROM job_deps WHERE parent_id = NEW.id
                    UNION
                    SELECT e.child_id FROM job_deps e JOIN d ON e.parent_id = d.id)
                SELECT id FROM d)
            ORDER BY c.id FOR UPDATE;
        UPDATE jobs c SET status = 'cancelled', finished_at = now(), updated_at = now(),
               last_error = 'upstream step "' || COALESCE(NEW.step, NEW.id::text) || '" ' || NEW.status
        WHERE c.status = 'waiting' AND c.id IN (
                WITH RECURSIVE d(id) AS (
                    SELECT child_id FROM job_deps WHERE parent_id = NEW.id
                    UNION
                    SELECT e.child_id FROM job_deps e JOIN d ON e.parent_id = d.id)
                SELECT id FROM d);

    ELSIF NEW.status = 'pending' AND OLD.status IN ('failed', 'dead') THEN
        -- Replay of a failed step: put its cancelled descendants back to waiting, with the counter recomputed from
        -- what is true now (a descendant with another still-failed parent keeps waiting for that one too). Only steps
        -- cancelled BECAUSE of an upstream failure come back; a step the user cancelled (last_error 'workflow
        -- cancelled') stays cancelled.
        PERFORM 1 FROM jobs c WHERE c.id IN (
                WITH RECURSIVE d(id) AS (
                    SELECT child_id FROM job_deps WHERE parent_id = NEW.id
                    UNION
                    SELECT e.child_id FROM job_deps e JOIN d ON e.parent_id = d.id)
                SELECT id FROM d)
            ORDER BY c.id FOR UPDATE;
        UPDATE jobs c SET status = 'waiting', finished_at = NULL, last_error = NULL, updated_at = now(),
               pending_deps = (SELECT count(*) FROM job_deps x JOIN jobs p ON p.id = x.parent_id
                               WHERE x.child_id = c.id AND p.status <> 'succeeded')
        WHERE c.status = 'cancelled' AND c.last_error LIKE 'upstream step %' AND c.id IN (
                WITH RECURSIVE d(id) AS (
                    SELECT child_id FROM job_deps WHERE parent_id = NEW.id
                    UNION
                    SELECT e.child_id FROM job_deps e JOIN d ON e.parent_id = d.id)
                SELECT id FROM d);
    END IF;
    RETURN NULL;
END
$$;

-- UPDATE OF status: heartbeats (which only move locked_until) never fire it. WHEN: rows outside a workflow never run
-- the function, so the hot path of plain jobs pays only the cost of evaluating this condition.
CREATE TRIGGER jobs_workflow_transition AFTER UPDATE OF status ON jobs
    FOR EACH ROW
    WHEN (NEW.workflow_id IS NOT NULL AND NEW.status IS DISTINCT FROM OLD.status)
    EXECUTE FUNCTION jobs_workflow_transition();
