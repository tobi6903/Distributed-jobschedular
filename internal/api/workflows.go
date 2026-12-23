package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"

	"github.com/vasistamagam/distributed-jobscheduler/internal/job"
	"github.com/vasistamagam/distributed-jobscheduler/internal/queue"
)

// WorkflowStore is the workflow persistence the API needs. It is optional: the routes exist only when it is set.
type WorkflowStore interface {
	EnqueueWorkflow(ctx context.Context, w job.WorkflowSpec) (queue.Workflow, bool, error)
	FindWorkflowBySpec(ctx context.Context, w job.WorkflowSpec) (queue.Workflow, error)
	GetWorkflow(ctx context.Context, tenantID, id string) (queue.Workflow, error)
	CancelWorkflow(ctx context.Context, tenantID, id string) (queue.Workflow, error)
}

// WorkflowObserver is an optional extension of Observer for workflow metrics.
type WorkflowObserver interface {
	WorkflowSubmitted(created bool, steps int)
}

func (s *Server) registerWorkflowRoutes() {
	s.route("POST /workflows", s.authed(s.submitWorkflow))
	s.route("GET /workflows/{id}", s.authed(s.getWorkflow))
	s.route("POST /workflows/{id}/cancel", s.authed(s.cancelWorkflow))
}

type stepRequest struct {
	Name           string          `json:"name"`
	Type           string          `json:"type"`
	Queue          string          `json:"queue"`
	Payload        json.RawMessage `json:"payload"`
	Priority       int             `json:"priority"`
	MaxAttempts    int             `json:"max_attempts"`
	TimeoutSeconds *int            `json:"timeout_seconds"`
	DependsOn      []string        `json:"depends_on"`
}

// workflowRequest is the POST /workflows body.
type workflowRequest struct {
	IdempotencyKey *string       `json:"idempotency_key"`
	EmitEvents     bool          `json:"emit_events"` // webhook events for every step (see POST /webhooks)
	Steps          []stepRequest `json:"steps"`
}

// spec turns the request into a WorkflowSpec, validating each step the same way POST /jobs validates a job and
// then the shape of the whole graph (names, dependencies, cycles).
func (q workflowRequest) spec(tenant, traceparent string) (job.WorkflowSpec, error) {
	if q.IdempotencyKey != nil && (len(*q.IdempotencyKey) == 0 || len(*q.IdempotencyKey) > 255) {
		return job.WorkflowSpec{}, errors.New("idempotency_key must be 1-255 chars")
	}
	w := job.WorkflowSpec{TenantID: tenant, IdempotencyKey: q.IdempotencyKey, Traceparent: traceparent, EmitEvents: q.EmitEvents}
	for i, st := range q.Steps {
		switch {
		case st.Queue != "" && !nameRE.MatchString(st.Queue):
			return w, fmt.Errorf("step %d: queue must be 1-128 chars: letters, digits, _ . : -", i+1)
		case st.Priority < -100 || st.Priority > 100:
			return w, fmt.Errorf("step %d: priority must be between -100 and 100", i+1)
		case st.MaxAttempts < 0 || st.MaxAttempts > 100:
			return w, fmt.Errorf("step %d: max_attempts must be between 1 and 100", i+1)
		case st.TimeoutSeconds != nil && (*st.TimeoutSeconds < 1 || *st.TimeoutSeconds > 86400):
			return w, fmt.Errorf("step %d: timeout_seconds must be between 1 and 86400", i+1)
		}
		w.Steps = append(w.Steps, job.StepSpec{
			Name: st.Name, Type: st.Type, Queue: st.Queue, Payload: st.Payload, Priority: int16(st.Priority),
			MaxAttempts: st.MaxAttempts, TimeoutSeconds: st.TimeoutSeconds, DependsOn: st.DependsOn,
		})
	}
	if err := w.Validate(); err != nil {
		return w, err
	}
	return w, nil
}

func (s *Server) submitWorkflow(w http.ResponseWriter, r *http.Request) {
	var req workflowRequest
	if err := decode(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	ctx, span := s.d.Tracer.Start(r.Context(), "workflow.enqueue")
	defer span.End()
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	tenant := tenantFrom(ctx)
	spec, err := req.spec(tenant, carrier.Get("traceparent"))
	if err != nil {
		writeError(w, http.StatusBadRequest, trimInvalid(err))
		return
	}

	// Backpressure applies to the steps that become runnable at once (the roots). Waiting steps are not backlog:
	// they cannot run yet. The consequence is documented in DESIGN.md section 22: a workflow can release a burst
	// later that was not admitted now, which the 200-step cap bounds.
	for _, root := range spec.Roots() {
		q := root.Queue
		if q == "" {
			q = job.DefaultQueue
		}
		if err := s.d.Jobs.Admit(ctx, tenant, q); err != nil {
			if errors.Is(err, queue.ErrBacklogFull) {
				// A retry of a submission we already accepted must still succeed even while the queue is full.
				if spec.IdempotencyKey != nil {
					if existing, ferr := s.d.Workflows.FindWorkflowBySpec(ctx, spec); ferr == nil {
						w.Header().Set("Location", "/workflows/"+existing.ID)
						writeJSON(w, http.StatusOK, existing)
						return
					}
				}
				s.d.Observer.JobRejected(q, "backlog_full")
				w.Header().Set("Retry-After", retryAfterSeconds)
				writeError(w, http.StatusTooManyRequests, "queue backlog limit reached; retry later")
				return
			}
			s.d.Logger.Error("admission check failed", "err", err)
			writeError(w, http.StatusServiceUnavailable, "could not enqueue workflow")
			return
		}
	}

	wf, created, err := s.d.Workflows.EnqueueWorkflow(ctx, spec)
	if err != nil {
		if errors.Is(err, job.ErrInvalidWorkflow) {
			writeError(w, http.StatusBadRequest, trimInvalid(err))
			return
		}
		span.RecordError(err)
		span.SetStatus(codes.Error, "enqueue workflow failed")
		s.d.Logger.Error("enqueue workflow failed", "err", err)
		writeError(w, http.StatusServiceUnavailable, "could not enqueue workflow")
		return
	}
	span.SetAttributes(attribute.String("workflow.id", wf.ID), attribute.Bool("workflow.created", created), attribute.Int("workflow.steps", len(wf.Steps)))
	if o, ok := s.d.Observer.(WorkflowObserver); ok {
		o.WorkflowSubmitted(created, len(wf.Steps))
	}
	status := http.StatusCreated // 200 when the idempotency key matched an earlier submission
	if !created {
		status = http.StatusOK
	}
	w.Header().Set("Location", "/workflows/"+wf.ID)
	writeJSON(w, status, wf)
}

func (s *Server) getWorkflow(w http.ResponseWriter, r *http.Request) {
	wf, err := s.d.Workflows.GetWorkflow(r.Context(), tenantFrom(r.Context()), r.PathValue("id"))
	s.respondWorkflow(w, wf, err)
}

func (s *Server) cancelWorkflow(w http.ResponseWriter, r *http.Request) {
	wf, err := s.d.Workflows.CancelWorkflow(r.Context(), tenantFrom(r.Context()), r.PathValue("id"))
	s.respondWorkflow(w, wf, err)
}

func (s *Server) respondWorkflow(w http.ResponseWriter, wf queue.Workflow, err error) {
	switch {
	case errors.Is(err, queue.ErrNotFound):
		// 404 (not 403) for other tenants' workflows so existence does not leak.
		writeError(w, http.StatusNotFound, "workflow not found")
	case err != nil:
		s.d.Logger.Error("workflow request failed", "err", err)
		writeError(w, http.StatusServiceUnavailable, "internal error")
	default:
		writeJSON(w, http.StatusOK, wf)
	}
}

// trimInvalid drops the "invalid workflow: " prefix: the status code already says it.
func trimInvalid(err error) string {
	msg := err.Error()
	const p = "invalid workflow: "
	if len(msg) > len(p) && msg[:len(p)] == p {
		return msg[len(p):]
	}
	return msg
}
