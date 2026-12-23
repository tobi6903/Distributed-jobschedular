package job

import (
	"errors"
	"fmt"
	"strings"
	"testing"
)

func step(name string, deps ...string) StepSpec {
	return StepSpec{Name: name, Type: "t", DependsOn: deps}
}

func spec(steps ...StepSpec) WorkflowSpec { return WorkflowSpec{TenantID: "acme", Steps: steps} }

func TestValidateAcceptsDAGs(t *testing.T) {
	tests := map[string]WorkflowSpec{
		"single step":                            spec(step("a")),
		"chain":                                  spec(step("a"), step("b", "a"), step("c", "b")),
		"diamond":                                spec(step("a"), step("b", "a"), step("c", "a"), step("d", "b", "c")),
		"fan-out":                                spec(step("a"), step("b", "a"), step("c", "a"), step("d", "a")),
		"fan-in":                                 spec(step("a"), step("b"), step("c"), step("d", "a", "b", "c")),
		"two roots, steps listed children-first": spec(step("join", "x", "y"), step("x"), step("y")),
		"independent steps":                      spec(step("a"), step("b")),
	}
	for name, w := range tests {
		if err := w.Validate(); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestValidateRejects(t *testing.T) {
	long := strings.Repeat("x", 129)
	tooMany := make([]StepSpec, MaxWorkflowSteps+1)
	for i := range tooMany {
		tooMany[i] = step(fmt.Sprintf("s%d", i))
	}
	manyDeps := []string{}
	deps := []StepSpec{}
	for i := 0; i <= MaxStepDeps; i++ {
		n := fmt.Sprintf("p%d", i)
		manyDeps = append(manyDeps, n)
		deps = append(deps, step(n))
	}
	deps = append(deps, step("sink", manyDeps...))

	tests := []struct {
		name string
		w    WorkflowSpec
		want string
	}{
		{"empty", spec(), "at least one step"},
		{"too many steps", spec(tooMany...), "at most"},
		{"bad name", spec(step("has space")), "name must be"},
		{"name too long", spec(step(long)), "name must be"},
		{"empty type", spec(StepSpec{Name: "a"}), "type is required"},
		{"duplicate names", spec(step("a"), step("a")), `duplicate step name "a"`},
		{"unknown dependency", spec(step("a", "ghost")), `unknown step "ghost"`},
		{"self dependency", spec(step("a", "a")), "depends on itself"},
		{"duplicate dependency", spec(step("a"), step("b", "a", "a")), "twice"},
		{"too many dependencies", spec(deps...), "at most 50 dependencies"},
		{"two-step cycle", spec(step("a", "b"), step("b", "a")), "dependency cycle: a -> b -> a"},
		{"three-step cycle", spec(step("a", "c"), step("b", "a"), step("c", "b")), "dependency cycle"},
	}
	for _, tt := range tests {
		err := tt.w.Validate()
		if err == nil {
			t.Errorf("%s: accepted, want error containing %q", tt.name, tt.want)
			continue
		}
		if !errors.Is(err, ErrInvalidWorkflow) || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: got %v, want ErrInvalidWorkflow containing %q", tt.name, err, tt.want)
		}
	}
}

// A cycle that sits behind healthy steps (and has a healthy branch beside it) is still found, and the reported path
// is a real cycle, not just the leftover steps.
func TestCycleIsFoundBehindHealthySteps(t *testing.T) {
	w := spec(step("ok"), step("after-ok", "ok"), step("x", "after-ok", "z"), step("y", "x"), step("z", "y"))
	err := w.Validate()
	if err == nil || !strings.Contains(err.Error(), "dependency cycle: ") {
		t.Fatalf("err = %v", err)
	}
	path := strings.Split(strings.TrimPrefix(err.Error()[strings.Index(err.Error(), "dependency cycle: "):], "dependency cycle: "), " -> ")
	if len(path) < 3 || path[0] != path[len(path)-1] {
		t.Fatalf("reported path %v is not a closed loop", path)
	}
	for _, n := range path {
		if n == "ok" || n == "after-ok" {
			t.Fatalf("path %v includes a step that is not on the cycle", path)
		}
	}
}

func TestRoots(t *testing.T) {
	w := spec(step("join", "a", "b"), step("a"), step("b"), step("c", "a"))
	roots := w.Roots()
	if len(roots) != 2 || roots[0].Name != "a" || roots[1].Name != "b" {
		t.Fatalf("roots = %v", roots)
	}
}

func TestDeriveWorkflowStatus(t *testing.T) {
	tests := []struct {
		name  string
		steps []Status
		want  WorkflowStatus
	}{
		{"all succeeded", []Status{StatusSucceeded, StatusSucceeded}, WorkflowSucceeded},
		{"a step still waiting", []Status{StatusSucceeded, StatusWaiting}, WorkflowRunning},
		{"a step running beside a dead one", []Status{StatusDead, StatusRunning}, WorkflowRunning},
		{"retrying counts as running", []Status{StatusSucceeded, StatusRetrying}, WorkflowRunning},
		{"dead with cancelled descendants", []Status{StatusSucceeded, StatusDead, StatusCancelled}, WorkflowFailed},
		{"failed", []Status{StatusFailed, StatusCancelled}, WorkflowFailed},
		{"only cancelled and succeeded", []Status{StatusSucceeded, StatusCancelled}, WorkflowCancelled},
		{"all cancelled", []Status{StatusCancelled}, WorkflowCancelled},
	}
	for _, tt := range tests {
		if got := DeriveWorkflowStatus(tt.steps); got != tt.want {
			t.Errorf("%s: got %s, want %s", tt.name, got, tt.want)
		}
	}
}
