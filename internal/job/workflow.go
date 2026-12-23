package job

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
)

// Limits on a workflow's size. A step's dependents are locked and updated in one transaction when it finishes,
// so the sizes are bounded to keep that transaction short.
const (
	MaxWorkflowSteps = 200
	MaxStepDeps      = 50
)

// ErrInvalidWorkflow is returned (wrapped) for every problem with a submitted workflow, so the API can answer 400.
var ErrInvalidWorkflow = errors.New("invalid workflow")

var stepNameRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$`)

// StepSpec is one step of a workflow: a job plus the names of the steps that must succeed before it may run.
type StepSpec struct {
	Name           string
	Type           string
	Queue          string
	Payload        json.RawMessage
	Priority       int16
	MaxAttempts    int
	TimeoutSeconds *int
	DependsOn      []string
}

// WorkflowSpec is the input to EnqueueWorkflow. Steps may be listed in any order.
type WorkflowSpec struct {
	TenantID string
	// IdempotencyKey makes the submission safe to retry: the same key returns the same workflow. It is stored
	// per step as "wf:<key>:<step>", inside the tenant's existing idempotency-key namespace.
	IdempotencyKey *string
	Traceparent    string
	EmitEvents     bool // every step writes a lifecycle event to the outbox when it finishes
	Steps          []StepSpec
}

func invalid(format string, a ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalidWorkflow, fmt.Sprintf(format, a...))
}

// Validate checks the shape of the workflow: size, names, that every dependency exists, and that the dependency
// graph has no cycle (a cycle would leave its steps waiting for each other forever). The error names the problem,
// including the cycle path.
func (w WorkflowSpec) Validate() error {
	if len(w.Steps) == 0 {
		return invalid("a workflow needs at least one step")
	}
	if len(w.Steps) > MaxWorkflowSteps {
		return invalid("at most %d steps (got %d)", MaxWorkflowSteps, len(w.Steps))
	}
	index := make(map[string]int, len(w.Steps))
	for i, s := range w.Steps {
		if !stepNameRE.MatchString(s.Name) {
			return invalid("step %d: name must be 1-128 chars: letters, digits, _ . : -", i+1)
		}
		if _, dup := index[s.Name]; dup {
			return invalid("duplicate step name %q", s.Name)
		}
		index[s.Name] = i
		if !stepNameRE.MatchString(s.Type) {
			return invalid("step %q: type is required (1-128 chars: letters, digits, _ . : -)", s.Name)
		}
	}
	for _, s := range w.Steps {
		if len(s.DependsOn) > MaxStepDeps {
			return invalid("step %q: at most %d dependencies", s.Name, MaxStepDeps)
		}
		seen := map[string]bool{}
		for _, d := range s.DependsOn {
			switch {
			case d == s.Name:
				return invalid("step %q depends on itself", s.Name)
			case seen[d]:
				return invalid("step %q lists dependency %q twice", s.Name, d)
			}
			if _, ok := index[d]; !ok {
				return invalid("step %q depends on unknown step %q", s.Name, d)
			}
			seen[d] = true
		}
	}
	return w.checkAcyclic(index)
}

// checkAcyclic runs Kahn's algorithm. Whatever cannot be ordered lies on or behind a cycle; one cycle is then
// recovered by walking dependencies among the leftover steps so the message can show it.
func (w WorkflowSpec) checkAcyclic(index map[string]int) error {
	indeg := make([]int, len(w.Steps))
	children := make([][]int, len(w.Steps))
	for i, s := range w.Steps {
		indeg[i] = len(s.DependsOn)
		for _, d := range s.DependsOn {
			children[index[d]] = append(children[index[d]], i)
		}
	}
	var queue []int
	for i, n := range indeg {
		if n == 0 {
			queue = append(queue, i)
		}
	}
	done := 0
	for len(queue) > 0 {
		i := queue[0]
		queue = queue[1:]
		done++
		for _, c := range children[i] {
			if indeg[c]--; indeg[c] == 0 {
				queue = append(queue, c)
			}
		}
	}
	if done == len(w.Steps) {
		return nil
	}
	// Every leftover step still has an unresolved dependency that is itself leftover, so following one such
	// dependency repeatedly must revisit a step: that loop is a cycle.
	left := map[string]bool{}
	for i, n := range indeg {
		if n > 0 {
			left[w.Steps[i].Name] = true
		}
	}
	start := ""
	for _, s := range w.Steps {
		if left[s.Name] {
			start = s.Name
			break
		}
	}
	path, pos := []string{}, map[string]int{}
	for cur := start; ; {
		if at, ok := pos[cur]; ok {
			return invalid("dependency cycle: %s", strings.Join(append(path[at:], cur), " -> "))
		}
		pos[cur] = len(path)
		path = append(path, cur)
		next := ""
		for _, d := range w.Steps[index[cur]].DependsOn {
			if left[d] {
				next = d
				break
			}
		}
		if next == "" { // unreachable by construction; fail safe rather than index with ""
			return invalid("dependency cycle involving %q", cur)
		}
		cur = next
	}
}

// Roots returns the steps with no dependencies: the ones that start running immediately.
func (w WorkflowSpec) Roots() []StepSpec {
	var out []StepSpec
	for _, s := range w.Steps {
		if len(s.DependsOn) == 0 {
			out = append(out, s)
		}
	}
	return out
}

// WorkflowStatus is the derived state of a whole workflow.
type WorkflowStatus string

const (
	WorkflowRunning   WorkflowStatus = "running"   // some step is waiting, pending, retrying or running
	WorkflowSucceeded WorkflowStatus = "succeeded" // every step succeeded
	WorkflowFailed    WorkflowStatus = "failed"    // nothing left to run and at least one step failed or died
	WorkflowCancelled WorkflowStatus = "cancelled" // nothing left to run, nothing failed, some step was cancelled
)

// DeriveWorkflowStatus computes a workflow's status from its steps' statuses. A waiting step counts as work
// still to do because its parents can still succeed: when a parent gives up, its descendants are cancelled at
// once, so a waiting step never outlives the possibility of running.
func DeriveWorkflowStatus(steps []Status) WorkflowStatus {
	var failed, cancelled bool
	for _, s := range steps {
		switch s {
		case StatusWaiting, StatusPending, StatusRetrying, StatusRunning:
			return WorkflowRunning
		case StatusFailed, StatusDead:
			failed = true
		case StatusCancelled:
			cancelled = true
		}
	}
	switch {
	case failed:
		return WorkflowFailed
	case cancelled:
		return WorkflowCancelled
	}
	return WorkflowSucceeded
}

// SortedDeps returns a copy of deps in a stable order (used for deterministic output).
func SortedDeps(deps []string) []string {
	out := append([]string(nil), deps...)
	sort.Strings(out)
	return out
}
