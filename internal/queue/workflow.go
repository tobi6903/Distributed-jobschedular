package queue

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/vasistamagam/distributed-jobscheduler/internal/job"
)

// WorkflowStep is one step of a workflow as the API reports it.
type WorkflowStep struct {
	Name       string     `json:"name"`
	JobID      string     `json:"job_id"`
	Type       string     `json:"type"`
	Queue      string     `json:"queue"`
	Status     job.Status `json:"status"`
	DependsOn  []string   `json:"depends_on"`
	Attempts   int        `json:"attempts"`
	LastError  *string    `json:"last_error,omitempty"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
}

// Workflow is a set of jobs that share a workflow_id, plus a status derived from its steps.
type Workflow struct {
	ID        string             `json:"id"`
	Status    job.WorkflowStatus `json:"status"`
	CreatedAt time.Time          `json:"created_at"`
	Steps     []WorkflowStep     `json:"steps"`
}

func newUUID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("uuid: %w", err)
	}
	b[6] = b[6]&0x0f | 0x40 // version 4
	b[8] = b[8]&0x3f | 0x80 // RFC 4122 variant
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:]), nil
}

// stepKey is the per-step idempotency key of a workflow submitted with a key. The length prefix makes the
// encoding unambiguous: without it key "a" with step "b:c" and key "a:b" with step "c" would collide.
func stepKey(workflowKey, step string) string {
	return fmt.Sprintf("wf:%d:%s:%s", len(workflowKey), workflowKey, step)
}

// EnqueueWorkflow creates every step and every dependency edge in ONE transaction, so a workflow is either
// fully there or not at all (a crash mid-submit leaves nothing behind). Steps with no dependencies are pending and
// start at once; the others are waiting until their last parent succeeds (see migration 000008).
//
// created is false when w.IdempotencyKey matched an earlier submission: that workflow is returned unchanged.
func (s *Store) EnqueueWorkflow(ctx context.Context, w job.WorkflowSpec) (wf Workflow, created bool, err error) {
	if err := w.Validate(); err != nil {
		return Workflow{}, false, err
	}
	wfID, err := newUUID()
	if err != nil {
		return Workflow{}, false, err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Workflow{}, false, fmt.Errorf("enqueue workflow: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }() // no-op after Commit

	b := &pgx.Batch{}
	for _, st := range w.Steps {
		q := st.Queue
		if q == "" {
			q = job.DefaultQueue
		}
		payload := st.Payload
		if len(payload) == 0 || string(payload) == "null" {
			payload = json.RawMessage(`{}`)
		}
		maxAttempts := st.MaxAttempts
		if maxAttempts == 0 {
			maxAttempts = job.DefaultMaxAttempts
		}
		var key *string
		if w.IdempotencyKey != nil {
			k := stepKey(*w.IdempotencyKey, st.Name)
			key = &k
		}
		var tp *string
		if w.Traceparent != "" {
			tp = &w.Traceparent
		}
		status := job.StatusPending
		if len(st.DependsOn) > 0 {
			status = job.StatusWaiting
		}
		b.Queue(`
			INSERT INTO jobs (tenant_id, queue, type, payload, priority, status, max_attempts, timeout_seconds,
			                  idempotency_key, traceparent, workflow_id, step, pending_deps, emit_events)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
			ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
			RETURNING id::text`,
			w.TenantID, q, st.Type, payload, st.Priority, string(status), maxAttempts, st.TimeoutSeconds,
			key, tp, wfID, st.Name, len(st.DependsOn), w.EmitEvents)
	}
	br := tx.SendBatch(ctx, b)
	ids := make([]string, len(w.Steps))
	conflict := false
	for i := range w.Steps {
		if err := br.QueryRow().Scan(&ids[i]); err != nil {
			if errors.Is(err, pgx.ErrNoRows) { // ON CONFLICT DO NOTHING: this key already exists
				conflict = true
				continue
			}
			_ = br.Close()
			return Workflow{}, false, fmt.Errorf("enqueue workflow: insert step %q: %w", w.Steps[i].Name, err)
		}
	}
	if err := br.Close(); err != nil {
		return Workflow{}, false, fmt.Errorf("enqueue workflow: insert steps: %w", err)
	}
	if conflict {
		// A retry of an accepted submission. Return the workflow that is already there.
		_ = tx.Rollback(ctx)
		existing, ferr := s.FindWorkflowBySpec(ctx, w)
		if ferr != nil {
			return Workflow{}, false, fmt.Errorf("enqueue workflow: key exists but its workflow cannot be read: %w", ferr)
		}
		return existing, false, nil
	}

	index := make(map[string]string, len(w.Steps))
	for i, st := range w.Steps {
		index[st.Name] = ids[i]
	}
	var parents, children []string
	for i, st := range w.Steps {
		for _, d := range st.DependsOn {
			parents = append(parents, index[d])
			children = append(children, ids[i])
		}
	}
	if len(parents) > 0 {
		if _, err := tx.Exec(ctx, `INSERT INTO job_deps (parent_id, child_id) SELECT * FROM unnest($1::uuid[], $2::uuid[])`,
			parents, children); err != nil {
			return Workflow{}, false, fmt.Errorf("enqueue workflow: insert dependencies: %w", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return Workflow{}, false, fmt.Errorf("enqueue workflow: commit: %w", err)
	}
	if s.notifier != nil {
		for _, r := range w.Roots() {
			q := r.Queue
			if q == "" {
				q = job.DefaultQueue
			}
			s.notifier.Notify(q)
		}
	}
	wf, err = s.getWorkflow(ctx, w.TenantID, wfID)
	return wf, true, err
}

// FindWorkflowBySpec returns the workflow an earlier submission with the same idempotency key created, or
// ErrNotFound. The API uses it so a retry of an accepted submit succeeds even while the queue is full.
func (s *Store) FindWorkflowBySpec(ctx context.Context, w job.WorkflowSpec) (Workflow, error) {
	if w.IdempotencyKey == nil || len(w.Steps) == 0 {
		return Workflow{}, ErrNotFound
	}
	var id string
	err := s.pool.QueryRow(ctx, `SELECT workflow_id::text FROM jobs WHERE tenant_id = $1 AND idempotency_key = $2 AND workflow_id IS NOT NULL`,
		w.TenantID, stepKey(*w.IdempotencyKey, w.Steps[0].Name)).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return Workflow{}, ErrNotFound
	}
	if err != nil {
		return Workflow{}, fmt.Errorf("find workflow by key: %w", err)
	}
	return s.getWorkflow(ctx, w.TenantID, id)
}

// GetWorkflow returns a workflow with every step's current status, scoped to the tenant (another tenant's
// workflow is ErrNotFound, so its existence does not leak).
func (s *Store) GetWorkflow(ctx context.Context, tenantID, id string) (Workflow, error) {
	return s.getWorkflow(ctx, tenantID, id)
}

func (s *Store) getWorkflow(ctx context.Context, tenantID, id string) (Workflow, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT j.id::text, j.step, j.type, j.queue, j.status, j.attempts, j.last_error, j.finished_at, j.created_at,
		       COALESCE((SELECT array_agg(p.step ORDER BY p.step) FROM job_deps d JOIN jobs p ON p.id = d.parent_id
		                 WHERE d.child_id = j.id), '{}')
		FROM jobs j WHERE j.workflow_id = $1 AND j.tenant_id = $2
		ORDER BY j.created_at, j.step`, id, tenantID)
	if err != nil {
		if isInvalidUUID(err) {
			return Workflow{}, ErrNotFound
		}
		return Workflow{}, fmt.Errorf("get workflow: %w", err)
	}
	defer rows.Close()
	wf := Workflow{ID: id}
	var statuses []job.Status
	for rows.Next() {
		var st WorkflowStep
		var status string
		var created time.Time
		if err := rows.Scan(&st.JobID, &st.Name, &st.Type, &st.Queue, &status, &st.Attempts, &st.LastError, &st.FinishedAt, &created, &st.DependsOn); err != nil {
			return Workflow{}, fmt.Errorf("get workflow scan: %w", err)
		}
		st.Status = job.Status(status)
		if wf.CreatedAt.IsZero() || created.Before(wf.CreatedAt) {
			wf.CreatedAt = created
		}
		wf.Steps = append(wf.Steps, st)
		statuses = append(statuses, st.Status)
	}
	if err := rows.Err(); err != nil {
		if isInvalidUUID(err) {
			return Workflow{}, ErrNotFound
		}
		return Workflow{}, fmt.Errorf("get workflow rows: %w", err)
	}
	if len(wf.Steps) == 0 {
		return Workflow{}, ErrNotFound
	}
	wf.Status = job.DeriveWorkflowStatus(statuses)
	return wf, nil
}

// CancelWorkflow cancels every step that has not started: waiting, pending and retrying steps become cancelled.
// A running step is not interrupted (it finishes, and its success releases nothing because its dependents are
// already cancelled). Calling it again, or on a finished workflow, changes nothing.
func (s *Store) CancelWorkflow(ctx context.Context, tenantID, id string) (Workflow, error) {
	if _, err := s.getWorkflow(ctx, tenantID, id); err != nil { // 404 first, and the tenant check
		return Workflow{}, err
	}
	// Rows are locked in id order first (the same order the workflow trigger uses), so a cancel racing with a step
	// finishing cannot deadlock with it.
	if _, err := s.pool.Exec(ctx, `
		WITH todo AS (
		    SELECT id FROM jobs
		    WHERE workflow_id = $1 AND tenant_id = $2 AND status IN ('waiting', 'pending', 'retrying')
		    ORDER BY id FOR UPDATE)
		UPDATE jobs j SET status = 'cancelled', finished_at = now(), updated_at = now(), last_error = 'workflow cancelled'
		FROM todo WHERE j.id = todo.id AND j.status IN ('waiting', 'pending', 'retrying')`, id, tenantID); err != nil {
		return Workflow{}, fmt.Errorf("cancel workflow: %w", err)
	}
	return s.getWorkflow(ctx, tenantID, id)
}

// NotifyReleased hints that the steps released by a just-succeeded parent are runnable now, so idle workers
// claim them at once instead of at their next poll. Best effort and a no-op without a Notifier: the poll finds
// them anyway. Call it after the parent's completion has committed.
func (s *Store) NotifyReleased(ctx context.Context, parentID string) {
	if s.notifier == nil {
		return
	}
	rows, err := s.pool.Query(ctx, `
		SELECT DISTINCT queue FROM jobs
		WHERE id IN (SELECT child_id FROM job_deps WHERE parent_id = $1) AND status = 'pending'`, parentID)
	if err != nil {
		return
	}
	defer rows.Close()
	for rows.Next() {
		var q string
		if rows.Scan(&q) == nil {
			s.notifier.Notify(q)
		}
	}
}
