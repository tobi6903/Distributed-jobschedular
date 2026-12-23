package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func envMap(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

func TestArgumentErrors(t *testing.T) {
	tests := []struct {
		name string
		args []string
		env  map[string]string
		want string
	}{
		{"no args", nil, nil, "usage"},
		{"unknown command", []string{"frobnicate"}, nil, "unknown command"},
		{"api command without key", []string{"get", "x"}, nil, "JOBCTL_API_KEY"},
		{"submit without type", []string{"submit"}, map[string]string{"JOBCTL_API_KEY": "k"}, "-type is required"},
		{"submit bad payload", []string{"submit", "-type", "t", "-payload", "{nope"}, map[string]string{"JOBCTL_API_KEY": "k"}, "not valid JSON"},
		{"get without id", []string{"get"}, map[string]string{"JOBCTL_API_KEY": "k"}, "expected a job id"},
		{"schedule without sub", []string{"schedule"}, map[string]string{"JOBCTL_API_KEY": "k"}, "expected create"},
		{"schedule create missing flags", []string{"schedule", "create", "-name", "x"}, map[string]string{"JOBCTL_API_KEY": "k"}, "are required"},
		{"migrate without db", []string{"migrate", "up"}, nil, "DATABASE_URL"},
		{"create-key without tenant", []string{"create-key"}, map[string]string{"DATABASE_URL": "x"}, "-tenant is required"},
		{"limits without db", []string{"limits", "list"}, nil, "DATABASE_URL"},
		{"limits no sub", []string{"limits"}, map[string]string{"DATABASE_URL": "x"}, "expected set"},
		{"migrate bad sub", []string{"migrate", "sideways"}, map[string]string{"DATABASE_URL": "x"}, "unknown subcommand"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := run(context.Background(), tt.args, io.Discard, envMap(tt.env))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err=%v want substring %q", err, tt.want)
			}
		})
	}
}

func TestSubmitAndGetAgainstServer(t *testing.T) {
	var gotBody map[string]any
	var gotAuth string
	polls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		switch {
		case r.Method == "POST" && r.URL.Path == "/jobs":
			_ = json.NewDecoder(r.Body).Decode(&gotBody)
			w.WriteHeader(201)
			_, _ = io.WriteString(w, `{"id":"abc","status":"pending"}`)
		case r.Method == "GET" && r.URL.Path == "/jobs/abc":
			polls++
			st := "running"
			if polls >= 2 {
				st = "succeeded"
			}
			_, _ = io.WriteString(w, `{"id":"abc","status":"`+st+`"}`)
		case r.URL.Path == "/jobs/missing/replay":
			w.WriteHeader(404)
			_, _ = io.WriteString(w, `{"error":"job not found"}`)
		}
	}))
	defer srv.Close()
	env := envMap(map[string]string{"JOBCTL_URL": srv.URL, "JOBCTL_API_KEY": "secret"})

	var out bytes.Buffer
	err := run(context.Background(), []string{"submit", "-type", "noop", "-payload", `{"a":1}`, "-priority", "5", "-key", "k1", "-delay", "2.5"}, &out, env)
	if err != nil {
		t.Fatal(err)
	}
	if gotAuth != "Bearer secret" || gotBody["type"] != "noop" || gotBody["priority"] != float64(5) ||
		gotBody["idempotency_key"] != "k1" || gotBody["delay_seconds"] != 2.5 {
		t.Fatalf("auth=%q body=%v", gotAuth, gotBody)
	}
	if !strings.Contains(out.String(), `"id": "abc"`) {
		t.Fatalf("output: %s", out.String())
	}

	out.Reset()
	if err := run(context.Background(), []string{"get", "-wait", "abc"}, &out, env); err != nil {
		t.Fatal(err)
	}
	if polls < 2 || !strings.Contains(out.String(), "succeeded") {
		t.Fatalf("-wait should poll until terminal: polls=%d out=%s", polls, out.String())
	}

	err = run(context.Background(), []string{"replay", "missing"}, io.Discard, env)
	if err == nil || !strings.Contains(err.Error(), "job not found") {
		t.Fatalf("server error should surface: %v", err)
	}
}

func TestWebhookCommandsAgainstServer(t *testing.T) {
	type call struct {
		method, path string
		body         map[string]any
	}
	var calls []call
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		calls = append(calls, call{r.Method, r.URL.RequestURI(), body})
		if r.Method == "DELETE" {
			w.WriteHeader(204)
			return
		}
		_, _ = io.WriteString(w, `{"id":"w1","secret":"whsec_x"}`)
	}))
	defer srv.Close()
	env := envMap(map[string]string{"JOBCTL_API_KEY": "k", "JOBCTL_URL": srv.URL})
	run1 := func(args ...string) string {
		t.Helper()
		var out bytes.Buffer
		if err := run(context.Background(), args, &out, env); err != nil {
			t.Fatalf("%v: %v", args, err)
		}
		return out.String()
	}

	out := run1("webhook", "create", "-url", "https://h.example/x", "-events", "job.dead,job.failed")
	if !strings.Contains(out, "shown only now") || !strings.Contains(out, "whsec_x") {
		t.Errorf("create output must warn that the secret is shown once: %q", out)
	}
	run1("webhook", "list")
	run1("webhook", "disable", "w1")
	run1("webhook", "enable", "w1")
	run1("webhook", "deliveries", "w1", "-status", "dead", "-limit", "5")
	run1("webhook", "deliveries", "w1")
	run1("webhook", "redrive", "w1")
	if out := run1("webhook", "delete", "w1"); !strings.Contains(out, "deleted") {
		t.Errorf("delete output = %q", out)
	}
	run1("submit", "-type", "noop", "-emit-events")

	want := []struct{ method, path string }{
		{"POST", "/webhooks"}, {"GET", "/webhooks"}, {"PATCH", "/webhooks/w1"}, {"PATCH", "/webhooks/w1"},
		{"GET", "/webhooks/w1/deliveries?status=dead&limit=5"}, {"GET", "/webhooks/w1/deliveries"},
		{"POST", "/webhooks/w1/redrive"}, {"DELETE", "/webhooks/w1"}, {"POST", "/jobs"},
	}
	if len(calls) != len(want) {
		t.Fatalf("%d requests, want %d: %+v", len(calls), len(want), calls)
	}
	for i, w := range want {
		if calls[i].method != w.method || calls[i].path != w.path {
			t.Errorf("request %d = %s %s, want %s %s", i, calls[i].method, calls[i].path, w.method, w.path)
		}
	}
	if ev, _ := calls[0].body["events"].([]any); len(ev) != 2 || ev[0] != "job.dead" {
		t.Errorf("events not sent as a list: %v", calls[0].body)
	}
	if calls[2].body["enabled"] != false || calls[3].body["enabled"] != true {
		t.Errorf("disable/enable bodies: %v %v", calls[2].body, calls[3].body)
	}
	if calls[len(calls)-1].body["emit_events"] != true {
		t.Errorf("submit -emit-events did not set emit_events: %v", calls[len(calls)-1].body)
	}
}

func TestWebhookArgumentErrors(t *testing.T) {
	env := envMap(map[string]string{"JOBCTL_API_KEY": "k"})
	for name, tc := range map[string]struct {
		args []string
		want string
	}{
		"no sub":                {[]string{"webhook"}, "expected create"},
		"create without url":    {[]string{"webhook", "create"}, "-url is required"},
		"get without id":        {[]string{"webhook", "get"}, "expected a webhook id"},
		"deliveries without id": {[]string{"webhook", "deliveries"}, "expected a webhook id"},
		"unknown":               {[]string{"webhook", "explode"}, "unknown subcommand"},
		"sink bad fail rate":    {[]string{"webhook-sink", "-fail-rate", "2"}, "-fail-rate"},
	} {
		err := run(context.Background(), tc.args, io.Discard, env)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want substring %q", name, err, tc.want)
		}
	}
}

func TestWebhookSinkServesAndStops(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	addr := "127.0.0.1:19097"
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, []string{"webhook-sink", "-addr", addr}, io.Discard, envMap(map[string]string{"SINK_SECRET": "s"}))
	}()
	var resp *http.Response
	var err error
	for i := 0; i < 50; i++ {
		if resp, err = http.Get("http://" + addr + "/stats"); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("sink never came up: %v", err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(b), `"received":0`) {
		t.Errorf("stats = %s", b)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("sink stop: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("sink did not stop on cancel")
	}
}
