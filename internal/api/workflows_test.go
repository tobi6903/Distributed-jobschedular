package api_test

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/vasistamagam/distributed-jobscheduler/internal/job"
	"github.com/vasistamagam/distributed-jobscheduler/internal/queue"
)

const diamond = `{"steps":[
  {"name":"extract","type":"noop"},
  {"name":"clean","type":"noop","depends_on":["extract"]},
  {"name":"enrich","type":"noop","depends_on":["extract"],"queue":"slow","priority":5},
  {"name":"load","type":"noop","depends_on":["clean","enrich"],"max_attempts":2}]}`

func steps(body map[string]any) map[string]map[string]any {
	out := map[string]map[string]any{}
	list, _ := body["steps"].([]any)
	for _, s := range list {
		m := s.(map[string]any)
		out[m["name"].(string)] = m
	}
	return out
}

func TestSubmitWorkflowReturnsTheGraph(t *testing.T) {
	f := setup(t)
	code, body := f.do(t, "POST", "/workflows", f.keyA, diamond)
	if code != http.StatusCreated {
		t.Fatalf("status %d: %v", code, body)
	}
	if body["status"] != "running" || body["id"] == "" {
		t.Fatalf("body: %v", body)
	}
	st := steps(body)
	if len(st) != 4 {
		t.Fatalf("steps: %v", st)
	}
	if st["extract"]["status"] != "pending" || st["load"]["status"] != "waiting" || st["clean"]["status"] != "waiting" {
		t.Fatalf("a root must be pending and the others waiting: %v", st)
	}
	deps := fmt.Sprint(st["load"]["depends_on"])
	if deps != "[clean enrich]" {
		t.Fatalf("load depends_on = %s", deps)
	}
	if st["enrich"]["queue"] != "slow" {
		t.Fatalf("per-step queue lost: %v", st["enrich"])
	}
	// the workflow is readable by id
	code, again := f.do(t, "GET", "/workflows/"+body["id"].(string), f.keyA, "")
	if code != 200 || len(steps(again)) != 4 {
		t.Fatalf("GET: %d %v", code, again)
	}
}

func TestSubmitWorkflowRejectsBadInput(t *testing.T) {
	f := setup(t)
	tests := []struct {
		name string
		body string
		want string
	}{
		{"no steps", `{"steps":[]}`, "at least one step"},
		{"unknown field", `{"steps":[{"name":"a","type":"t","nope":1}]}`, "invalid JSON"},
		{"cycle", `{"steps":[{"name":"a","type":"t","depends_on":["b"]},{"name":"b","type":"t","depends_on":["a"]}]}`, "dependency cycle: a -> b -> a"},
		{"unknown dependency", `{"steps":[{"name":"a","type":"t","depends_on":["x"]}]}`, `unknown step "x"`},
		{"duplicate names", `{"steps":[{"name":"a","type":"t"},{"name":"a","type":"t"}]}`, "duplicate step name"},
		{"bad type", `{"steps":[{"name":"a","type":"has space"}]}`, "type is required"},
		{"bad queue", `{"steps":[{"name":"a","type":"t","queue":"bad queue"}]}`, "queue must be"},
		{"bad priority", `{"steps":[{"name":"a","type":"t","priority":999}]}`, "priority"},
		{"bad max_attempts", `{"steps":[{"name":"a","type":"t","max_attempts":500}]}`, "max_attempts"},
		{"bad timeout", `{"steps":[{"name":"a","type":"t","timeout_seconds":0}]}`, "timeout_seconds"},
		{"bad idempotency key", `{"idempotency_key":"","steps":[{"name":"a","type":"t"}]}`, "idempotency_key"},
	}
	for _, tt := range tests {
		code, body := f.do(t, "POST", "/workflows", f.keyA, tt.body)
		msg, _ := body["error"].(string)
		if code != http.StatusBadRequest || !strings.Contains(msg, tt.want) {
			t.Errorf("%s: %d %q, want 400 containing %q", tt.name, code, msg, tt.want)
		}
	}
	var n int
	_ = f.store.Pool().QueryRow(context.Background(), `SELECT count(*) FROM jobs`).Scan(&n)
	if n != 0 {
		t.Fatalf("%d rows were created by rejected submissions", n)
	}
}

func TestWorkflowRequiresAuthAndIsTenantScoped(t *testing.T) {
	f := setup(t)
	if code, _ := f.do(t, "POST", "/workflows", "", diamond); code != http.StatusUnauthorized {
		t.Fatalf("no key: %d", code)
	}
	_, body := f.do(t, "POST", "/workflows", f.keyA, diamond)
	id := body["id"].(string)
	if code, _ := f.do(t, "GET", "/workflows/"+id, f.keyB, ""); code != http.StatusNotFound {
		t.Fatalf("another tenant read the workflow: %d", code)
	}
	if code, _ := f.do(t, "POST", "/workflows/"+id+"/cancel", f.keyB, ""); code != http.StatusNotFound {
		t.Fatalf("another tenant cancelled the workflow: %d", code)
	}
	if code, _ := f.do(t, "GET", "/workflows/nope", f.keyA, ""); code != http.StatusNotFound {
		t.Fatalf("invalid id: %d", code)
	}
	// the tenant comes from the key, never from the body
	if code, _ := f.do(t, "POST", "/workflows", f.keyA, `{"tenant_id":"globex","steps":[{"name":"a","type":"t"}]}`); code != http.StatusBadRequest {
		t.Fatalf("tenant_id in the body must be rejected as an unknown field, got %d", code)
	}
}

func TestWorkflowIdempotencyKey(t *testing.T) {
	f := setup(t)
	body := `{"idempotency_key":"nightly-1","steps":[{"name":"a","type":"noop"},{"name":"b","type":"noop","depends_on":["a"]}]}`
	code, first := f.do(t, "POST", "/workflows", f.keyA, body)
	if code != http.StatusCreated {
		t.Fatalf("first: %d %v", code, first)
	}
	code, second := f.do(t, "POST", "/workflows", f.keyA, body)
	if code != http.StatusOK || second["id"] != first["id"] {
		t.Fatalf("retry: %d, ids %v vs %v", code, second["id"], first["id"])
	}
}

// With the queue full, a NEW workflow is refused with 429, but a retry of one already accepted still succeeds.
func TestWorkflowBackpressureAndIdempotentRetryWhileFull(t *testing.T) {
	f := setup(t)
	f.store.SetLimitCacheTTL(0, 0)
	one := 1
	if err := f.store.SetLimit(context.Background(), queue.Limit{Queue: "default", TenantID: "acme", MaxBacklog: &one}); err != nil {
		t.Fatal(err)
	}
	body := `{"idempotency_key":"k","steps":[{"name":"a","type":"noop"},{"name":"b","type":"noop","depends_on":["a"]}]}`
	if code, _ := f.do(t, "POST", "/workflows", f.keyA, body); code != http.StatusCreated {
		t.Fatalf("first submit: %d", code)
	}
	// the root is now pending: the backlog (1) is full
	code, out := f.do(t, "POST", "/workflows", f.keyA, `{"steps":[{"name":"a","type":"noop"}]}`)
	if code != http.StatusTooManyRequests {
		t.Fatalf("a new workflow into a full queue: %d %v", code, out)
	}
	code, out = f.do(t, "POST", "/workflows", f.keyA, body)
	if code != http.StatusOK {
		t.Fatalf("retry of an accepted workflow while full: %d %v", code, out)
	}
}

func TestCancelWorkflowEndpoint(t *testing.T) {
	f := setup(t)
	_, body := f.do(t, "POST", "/workflows", f.keyA, diamond)
	id := body["id"].(string)
	code, out := f.do(t, "POST", "/workflows/"+id+"/cancel", f.keyA, "")
	if code != 200 || out["status"] != "cancelled" {
		t.Fatalf("cancel: %d %v", code, out)
	}
	for name, st := range steps(out) {
		if st["status"] != "cancelled" {
			t.Errorf("step %s is %v, want cancelled", name, st["status"])
		}
	}
}

// Replaying a dead step through the existing job endpoint revives its cancelled descendants.
func TestReplayThroughTheJobEndpointRevivesTheWorkflow(t *testing.T) {
	f := setup(t)
	_, body := f.do(t, "POST", "/workflows", f.keyA, `{"steps":[{"name":"a","type":"noop"},{"name":"b","type":"noop","depends_on":["a"]}]}`)
	id := body["id"].(string)
	js, err := f.store.Claim(context.Background(), job.DefaultQueue, "w", 5, time.Minute)
	if err != nil || len(js) != 1 {
		t.Fatalf("claim: %v %v", js, err)
	}
	if err := f.store.Fail(context.Background(), js[0].Ref(), queue.FailParams{Status: job.StatusDead, Err: "boom"}); err != nil {
		t.Fatal(err)
	}
	_, out := f.do(t, "GET", "/workflows/"+id, f.keyA, "")
	if out["status"] != "failed" || steps(out)["b"]["status"] != "cancelled" {
		t.Fatalf("after the failure: %v", out)
	}
	if code, _ := f.do(t, "POST", "/jobs/"+js[0].ID+"/replay", f.keyA, ""); code != 200 {
		t.Fatalf("replay: %d", code)
	}
	_, out = f.do(t, "GET", "/workflows/"+id, f.keyA, "")
	if out["status"] != "running" || steps(out)["b"]["status"] != "waiting" || steps(out)["a"]["status"] != "pending" {
		t.Fatalf("after the replay: %v", out)
	}
	// and the job endpoint shows which workflow and step a job belongs to
	code, j := f.do(t, "GET", "/jobs/"+js[0].ID, f.keyA, "")
	if code != 200 || j["workflow_id"] != id || j["step"] != "a" {
		t.Fatalf("GET /jobs: %v", j)
	}
}
