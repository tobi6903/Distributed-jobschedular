-- Destructive: undelivered events and endpoint registrations are lost.
DROP TRIGGER jobs_emit_event ON jobs;
DROP FUNCTION jobs_emit_event();
DROP TABLE outbox;
DROP TABLE webhook_endpoints;
ALTER TABLE jobs DROP COLUMN emit_events;
