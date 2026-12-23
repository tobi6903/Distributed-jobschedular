-- Destructive: workflow rows use statuses the old schema does not allow, so they are deleted.
DROP TRIGGER jobs_workflow_transition ON jobs;
DROP FUNCTION jobs_workflow_transition();
DROP TABLE job_deps;
DELETE FROM jobs WHERE workflow_id IS NOT NULL OR status IN ('waiting', 'cancelled');
DROP INDEX jobs_finished_idx;
CREATE INDEX jobs_finished_idx ON jobs (finished_at) WHERE status IN ('succeeded', 'failed', 'dead');
DROP INDEX jobs_workflow_step_uq;
ALTER TABLE jobs DROP COLUMN pending_deps;
ALTER TABLE jobs DROP COLUMN step;
ALTER TABLE jobs DROP COLUMN workflow_id;
ALTER TABLE jobs DROP CONSTRAINT jobs_status_check;
ALTER TABLE jobs ADD CONSTRAINT jobs_status_check CHECK (status IN
    ('pending','running','succeeded','failed','retrying','dead')) NOT VALID;
ALTER TABLE jobs VALIDATE CONSTRAINT jobs_status_check;
