package api_test

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/vasistamagam/distributed-jobscheduler/internal/job"
)

const hookBody = `{"url":"https://hooks.example.com/jobs"}`

func newHook(t *testing.T, f *fixture, key string) map[string]any {
	t.Helper()
	code, body := f.do(t, "POST", "/webhooks", key, hookBody)
	if code != http.StatusCreated {
		t.Fatalf("create webhook: %d %v", code, body)
	}
	return body
}

func TestCreateWebhookShowsTheSecretOnce(t *testing.T) {
	f := setup(t)
	created := newHook(t, f, f.keyA)
	secret, _ := created["secret"].(string)
	if !strings.HasPrefix(secret, "whsec_") || created["enabled"] != true || created["id"] == "" {
		t.Fatalf("created = %v", created)
	}
	id := created["id"].(string)

	code, got := f.do(t, "GET", "/webhooks/"+id, f.keyA, "")
	if code != 200 || got["secret"] != nil {
		t.Fatalf("GET: %d %v: the secret must never be shown again", code, got)
	}
	code, list := f.do(t, "GET", "/webhooks", f.keyA, "")
	items, _ := list["webhooks"].([]any)
	if code != 200 || len(items) != 1 || items[0].(map[string]any)["secret"] != nil {
		t.Fatalf("list: %d %v", code, list)
	}
}

func TestCreateWebhookRejectsBadInput(t *testing.T) {
	f := setup(t)
	for _, tc := range []struct{ name, body, want string }{
		{"plain http", `{"url":"http://hooks.example.com/"}`, "must use https"},
		{"no url", `{}`, "not a valid absolute URL"},
		{"credentials", `{"url":"https://u:p@hooks.example.com/"}`, "credentials"},
		{"unknown event", `{"url":"https://hooks.example.com/","events":["job.exploded"]}`, "unknown event type"},
		{"unknown field", `{"url":"https://hooks.example.com/","secret":"mine"}`, "invalid JSON"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, body := f.do(t, "POST", "/webhooks", f.keyA, tc.body)
			if code != http.StatusBadRequest || !strings.Contains(fmt.Sprint(body["error"]), tc.want) {
				t.Fatalf("got %d %v, want 400 mentioning %q", code, body, tc.want)
			}
		})
	}
	if code, _ := f.do(t, "POST", "/webhooks", "", hookBody); code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated create: %d", code)
	}
}

func TestWebhookLifecycleAndTenantIsolation(t *testing.T) {
	f := setup(t)
	id := newHook(t, f, f.keyA)["id"].(string)

	// Another tenant sees nothing and can change nothing.
	for _, tc := range []struct{ method, path, body string }{
		{"GET", "/webhooks/" + id, ""},
		{"PATCH", "/webhooks/" + id, `{"enabled":false}`},
		{"DELETE", "/webhooks/" + id, ""},
		{"GET", "/webhooks/" + id + "/deliveries", ""},
		{"POST", "/webhooks/" + id + "/redrive", ""},
	} {
		if code, _ := f.do(t, tc.method, tc.path, f.keyB, tc.body); code != http.StatusNotFound {
			t.Errorf("%s %s as another tenant: %d, want 404", tc.method, tc.path, code)
		}
	}
	if _, list := f.do(t, "GET", "/webhooks", f.keyB, ""); len(list["webhooks"].([]any)) != 0 {
		t.Errorf("another tenant lists webhooks: %v", list)
	}

	code, patched := f.do(t, "PATCH", "/webhooks/"+id, f.keyA, `{"enabled":false}`)
	if code != 200 || patched["enabled"] != false {
		t.Fatalf("patch: %d %v", code, patched)
	}
	if code, _ := f.do(t, "PATCH", "/webhooks/"+id, f.keyA, `{}`); code != http.StatusBadRequest {
		t.Errorf("patch without enabled: %d", code)
	}
	if code, _ := f.do(t, "DELETE", "/webhooks/"+id, f.keyA, ""); code != http.StatusNoContent {
		t.Errorf("delete: %d", code)
	}
	if code, _ := f.do(t, "GET", "/webhooks/"+id, f.keyA, ""); code != http.StatusNotFound {
		t.Errorf("get after delete: %d", code)
	}
	if code, _ := f.do(t, "GET", "/webhooks/not-a-uuid", f.keyA, ""); code != http.StatusNotFound {
		t.Errorf("malformed id: %d, want 404", code)
	}
}

func TestWebhookLimit(t *testing.T) {
	f := setup(t)
	for i := 0; i < 10; i++ {
		newHook(t, f, f.keyA)
	}
	if code, body := f.do(t, "POST", "/webhooks", f.keyA, hookBody); code != http.StatusConflict {
		t.Fatalf("11th webhook: %d %v, want 409", code, body)
	}
	newHook(t, f, f.keyB) // the cap is per tenant
}

// The whole chain through the HTTP API: register a webhook, submit a job that opts in, finish it, and the event is
// in the outbox; a job that did not opt in leaves nothing.
func TestEmitEventsOnJobsAndWorkflows(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	id := newHook(t, f, f.keyA)["id"].(string)

	finish := func(n int) {
		t.Helper()
		got, err := f.store.Claim(ctx, job.DefaultQueue, "w1", n, time.Minute)
		if err != nil || len(got) != n {
			t.Fatalf("claim: %d jobs, err %v, want %d", len(got), err, n)
		}
		for _, j := range got {
			if err := f.store.Complete(ctx, j.Ref()); err != nil {
				t.Fatal(err)
			}
		}
	}
	deliveries := func() []any {
		t.Helper()
		code, body := f.do(t, "GET", "/webhooks/"+id+"/deliveries", f.keyA, "")
		if code != 200 {
			t.Fatalf("deliveries: %d %v", code, body)
		}
		return body["deliveries"].([]any)
	}

	f.do(t, "POST", "/jobs", f.keyA, `{"type":"noop"}`) // no emit_events
	finish(1)
	if n := len(deliveries()); n != 0 {
		t.Fatalf("a job that did not opt in produced %d events", n)
	}

	code, _ := f.do(t, "POST", "/jobs", f.keyA, `{"type":"noop","emit_events":true}`)
	if code != http.StatusCreated {
		t.Fatal(code)
	}
	finish(1)
	d := deliveries()
	if len(d) != 1 || d[0].(map[string]any)["event_type"] != "job.succeeded" || d[0].(map[string]any)["status"] != "pending" {
		t.Fatalf("deliveries = %v", d)
	}

	code, _ = f.do(t, "POST", "/workflows", f.keyA, `{"emit_events":true,"steps":[{"name":"a","type":"noop"},{"name":"b","type":"noop","depends_on":["a"]}]}`)
	if code != http.StatusCreated {
		t.Fatal(code)
	}
	finish(1) // a
	finish(1) // b, released by a
	if n := len(deliveries()); n != 3 {
		t.Fatalf("%d events after a two-step workflow, want 3 in total", n)
	}

	// status filter and limit validation
	if code, body := f.do(t, "GET", "/webhooks/"+id+"/deliveries?status=pending&limit=2", f.keyA, ""); code != 200 || len(body["deliveries"].([]any)) != 2 {
		t.Errorf("filtered list: %d %v", code, body)
	}
	if code, body := f.do(t, "GET", "/webhooks/"+id+"/deliveries?status=dead", f.keyA, ""); code != 200 || len(body["deliveries"].([]any)) != 0 {
		t.Errorf("dead list: %d %v", code, body)
	}
	for _, q := range []string{"?status=bogus", "?limit=0", "?limit=999", "?limit=x"} {
		if code, _ := f.do(t, "GET", "/webhooks/"+id+"/deliveries"+q, f.keyA, ""); code != http.StatusBadRequest {
			t.Errorf("deliveries%s: %d, want 400", q, code)
		}
	}
	if code, body := f.do(t, "POST", "/webhooks/"+id+"/redrive", f.keyA, ""); code != 200 || body["redriven"] != float64(0) {
		t.Errorf("redrive with nothing dead: %d %v", code, body)
	}
}
