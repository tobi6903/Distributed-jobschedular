package outbox_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/vasistamagam/distributed-jobscheduler/internal/job"
	"github.com/vasistamagam/distributed-jobscheduler/internal/outbox"
	"github.com/vasistamagam/distributed-jobscheduler/internal/queue"
	"github.com/vasistamagam/distributed-jobscheduler/internal/testdb"
)

const tenant = "acme"

type env struct {
	pool  *pgxpool.Pool
	jobs  *queue.Store
	hooks *outbox.Store
}

func newEnv(t *testing.T) env {
	t.Helper()
	pool := testdb.New(t, 20)
	return env{pool: pool, jobs: queue.New(pool), hooks: outbox.NewStore(pool, true)}
}

func (e env) endpoint(t *testing.T, tenantID, url string, events ...string) outbox.Endpoint {
	t.Helper()
	ep, err := e.hooks.Create(context.Background(), tenantID, url, events)
	if err != nil {
		t.Fatalf("create endpoint: %v", err)
	}
	return ep
}

// runningJob enqueues a job and claims it, returning its fence token.
func (e env) runningJob(t *testing.T, emit bool, maxAttempts int) job.Ref {
	t.Helper()
	ctx := context.Background()
	if _, _, err := e.jobs.Enqueue(ctx, job.NewJob{TenantID: tenant, Type: "t", MaxAttempts: maxAttempts, EmitEvents: emit,
		Payload: json.RawMessage(`{"secret":"do-not-leak"}`)}); err != nil {
		t.Fatal(err)
	}
	got, err := e.jobs.Claim(ctx, job.DefaultQueue, "w1", 1, time.Minute)
	if err != nil || len(got) != 1 {
		t.Fatalf("claim: %v %v", got, err)
	}
	return got[0].Ref()
}

type row struct {
	EventType string
	Status    string
	Payload   string
	JobID     string
	EventID   string
	Endpoint  string
}

func (e env) rows(t *testing.T) []row {
	t.Helper()
	r, err := e.pool.Query(context.Background(),
		`SELECT event_type, status, payload::text, job_id::text, event_id::text, endpoint_id::text FROM outbox ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	var out []row
	for r.Next() {
		var x row
		if err := r.Scan(&x.EventType, &x.Status, &x.Payload, &x.JobID, &x.EventID, &x.Endpoint); err != nil {
			t.Fatal(err)
		}
		out = append(out, x)
	}
	return out
}

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// ---- writing side: the trigger ----

// Every way a job reaches a terminal state writes its event in the same statement, because the trigger is on the
// table and not in any one Go function.
func TestTerminalTransitionWritesEvent(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		want string
		do   func(t *testing.T, e env)
	}{
		{"complete", "job.succeeded", func(t *testing.T, e env) {
			if err := e.jobs.Complete(ctx, e.runningJob(t, true, 3)); err != nil {
				t.Fatal(err)
			}
		}},
		{"complete batch", "job.succeeded", func(t *testing.T, e env) {
			if _, err := e.jobs.CompleteBatch(ctx, []job.Ref{e.runningJob(t, true, 3)}); err != nil {
				t.Fatal(err)
			}
		}},
		{"fail dead", "job.dead", func(t *testing.T, e env) {
			if err := e.jobs.Fail(ctx, e.runningJob(t, true, 3), queue.FailParams{Status: job.StatusDead, Err: "boom"}); err != nil {
				t.Fatal(err)
			}
		}},
		{"fail permanent", "job.failed", func(t *testing.T, e env) {
			if err := e.jobs.Fail(ctx, e.runningJob(t, true, 3), queue.FailParams{Status: job.StatusFailed, Err: "bad input"}); err != nil {
				t.Fatal(err)
			}
		}},
		{"reaper dead-letters an expired lease", "job.dead", func(t *testing.T, e env) {
			if _, _, err := e.jobs.Enqueue(ctx, job.NewJob{TenantID: tenant, Type: "t", MaxAttempts: 1, EmitEvents: true}); err != nil {
				t.Fatal(err)
			}
			if got, err := e.jobs.Claim(ctx, job.DefaultQueue, "w1", 1, time.Millisecond); err != nil || len(got) != 1 {
				t.Fatalf("claim: %v %v", got, err)
			}
			time.Sleep(30 * time.Millisecond)
			if res, err := e.jobs.Reap(ctx, 10); err != nil || res.Dead != 1 {
				t.Fatalf("reap: %+v %v", res, err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			ep := e.endpoint(t, tenant, "http://example.test/hook")
			tc.do(t, e)
			rows := e.rows(t)
			if len(rows) != 1 {
				t.Fatalf("got %d outbox rows, want 1: %+v", len(rows), rows)
			}
			r := rows[0]
			if r.EventType != tc.want || r.Status != "pending" || r.Endpoint != ep.ID {
				t.Errorf("row = %+v, want type %s pending for endpoint %s", r, tc.want, ep.ID)
			}
			var p struct {
				ID, Type string
				Data     map[string]any
			}
			if err := json.Unmarshal([]byte(r.Payload), &p); err != nil {
				t.Fatal(err)
			}
			if p.ID != r.EventID || p.Type != tc.want || p.Data["job_id"] != r.JobID {
				t.Errorf("payload %s does not match the row", r.Payload)
			}
			if strings.Contains(r.Payload, "do-not-leak") {
				t.Errorf("the job's own payload leaked into the event: %s", r.Payload)
			}
		})
	}
}

// Nothing is written for a job that did not opt in, for a retry (not an event: the job is not finished), or when
// nobody is subscribed.
func TestNoEventWhenNotWanted(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	e.endpoint(t, tenant, "http://example.test/hook")

	if err := e.jobs.Complete(ctx, e.runningJob(t, false, 3)); err != nil { // did not opt in
		t.Fatal(err)
	}
	ref := e.runningJob(t, true, 3) // opted in, but a retry is not terminal
	if err := e.jobs.Fail(ctx, ref, queue.FailParams{Status: job.StatusRetrying, Delay: time.Hour, Err: "try again"}); err != nil {
		t.Fatal(err)
	}
	if rows := e.rows(t); len(rows) != 0 {
		t.Fatalf("got %d events, want 0: %+v", len(rows), rows)
	}

	bare := newEnv(t) // opted in, but no endpoint exists
	if err := bare.jobs.Complete(ctx, bare.runningJob(t, true, 3)); err != nil {
		t.Fatal(err)
	}
	if rows := bare.rows(t); len(rows) != 0 {
		t.Fatalf("got %d events with no endpoint, want 0", len(rows))
	}
}

// One event fans out to every matching endpoint of the job's tenant and to no one else.
func TestFanOutAndFilters(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	all := e.endpoint(t, tenant, "http://a.test/")
	onlyOK := e.endpoint(t, tenant, "http://b.test/", "job.succeeded")
	onlyDead := e.endpoint(t, tenant, "http://c.test/", "job.dead")
	off := e.endpoint(t, tenant, "http://d.test/")
	if _, err := e.hooks.SetEnabled(ctx, tenant, off.ID, false); err != nil {
		t.Fatal(err)
	}
	e.endpoint(t, "other-tenant", "http://e.test/")

	if err := e.jobs.Complete(ctx, e.runningJob(t, true, 3)); err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	var eventID string
	for _, r := range e.rows(t) {
		got[r.Endpoint] = true
		if eventID != "" && r.EventID != eventID {
			t.Errorf("one event got two ids: %s and %s", eventID, r.EventID)
		}
		eventID = r.EventID
	}
	if len(got) != 2 || !got[all.ID] || !got[onlyOK.ID] || got[onlyDead.ID] || got[off.ID] {
		t.Errorf("fan-out reached %v, want exactly the unfiltered and the job.succeeded endpoints", got)
	}
}

// The point of the pattern: the event and the status change commit together or not at all.
func TestEventRollsBackWithTheStatusChange(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	e.endpoint(t, tenant, "http://example.test/hook")
	ref := e.runningJob(t, true, 3)

	tx, err := e.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `UPDATE jobs SET status = 'succeeded', locked_by = NULL, locked_until = NULL, finished_at = now() WHERE id = $1`, ref.ID); err != nil {
		t.Fatal(err)
	}
	var inTx int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM outbox`).Scan(&inTx); err != nil || inTx != 1 {
		t.Fatalf("inside the transaction: %d events (err %v), want 1", inTx, err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if rows := e.rows(t); len(rows) != 0 {
		t.Fatalf("event survived the rollback: %+v", rows)
	}
	if err := e.jobs.Complete(ctx, ref); err != nil { // the job is still running, so the real completion works
		t.Fatal(err)
	}
	if rows := e.rows(t); len(rows) != 1 {
		t.Fatalf("got %d events after the real commit, want 1", len(rows))
	}
}

// Workflow steps emit too, including steps cancelled by the cascade (the trigger fires for rows updated by another
// trigger).
func TestWorkflowStepsEmit(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	e.endpoint(t, tenant, "http://example.test/hook")
	wf, _, err := e.jobs.EnqueueWorkflow(ctx, job.WorkflowSpec{TenantID: tenant, EmitEvents: true, Steps: []job.StepSpec{
		{Name: "a", Type: "t", MaxAttempts: 1},
		{Name: "b", Type: "t", DependsOn: []string{"a"}},
		{Name: "c", Type: "t", DependsOn: []string{"b"}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	got, err := e.jobs.Claim(ctx, job.DefaultQueue, "w1", 5, time.Minute)
	if err != nil || len(got) != 1 {
		t.Fatalf("claim: %v %v", got, err)
	}
	if err := e.jobs.Fail(ctx, got[0].Ref(), queue.FailParams{Status: job.StatusDead, Err: "x"}); err != nil {
		t.Fatal(err)
	}
	counts := map[string]int{}
	for _, r := range e.rows(t) {
		counts[r.EventType]++
	}
	if counts["job.dead"] != 1 || counts["job.cancelled"] != 2 || len(counts) != 2 {
		t.Errorf("events = %v, want 1 job.dead (a) and 2 job.cancelled (b, c) for workflow %s", counts, wf.ID)
	}
}

// ---- enqueue side: the caller's transaction ----

func TestEnqueueTxIsAtomicWithTheCallersWrites(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	if _, err := e.pool.Exec(ctx, `CREATE TABLE orders (id int PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	place := func(id int, commit bool) {
		t.Helper()
		tx, err := e.pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if _, err := tx.Exec(ctx, `INSERT INTO orders VALUES ($1)`, id); err != nil {
			t.Fatal(err)
		}
		key := "order-" + string(rune('0'+id))
		if _, _, err := e.jobs.EnqueueTx(ctx, tx, job.NewJob{TenantID: tenant, Type: "send-receipt", IdempotencyKey: &key}); err != nil {
			t.Fatal(err)
		}
		if commit {
			if err := tx.Commit(ctx); err != nil {
				t.Fatal(err)
			}
		}
	}
	place(1, true)
	place(2, false) // rolled back: neither the order nor the job may exist

	var orders, jobs int
	_ = e.pool.QueryRow(ctx, `SELECT count(*) FROM orders`).Scan(&orders)
	_ = e.pool.QueryRow(ctx, `SELECT count(*) FROM jobs`).Scan(&jobs)
	if orders != 1 || jobs != 1 {
		t.Fatalf("orders=%d jobs=%d, want 1 and 1: the rolled-back order must leave no job", orders, jobs)
	}

	// The idempotency key still deduplicates inside a transaction.
	tx, _ := e.pool.Begin(ctx)
	defer func() { _ = tx.Rollback(ctx) }()
	key := "order-1"
	_, created, err := e.jobs.EnqueueTx(ctx, tx, job.NewJob{TenantID: tenant, Type: "send-receipt", IdempotencyKey: &key})
	if err != nil || created {
		t.Fatalf("second enqueue with the same key: created=%v err=%v, want created=false", created, err)
	}
}

// ---- endpoints ----

func TestEndpointRegistration(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	strict := outbox.NewStore(e.pool, false)

	for _, tc := range []struct {
		name   string
		store  *outbox.Store
		url    string
		events []string
		ok     bool
	}{
		{"https", strict, "https://hooks.example.com/x", nil, true},
		{"http refused in production mode", strict, "http://hooks.example.com/x", nil, false},
		{"http allowed in development mode", e.hooks, "http://localhost:9/x", nil, true},
		{"credentials in url", strict, "https://u:p@hooks.example.com/", nil, false},
		{"no host", strict, "https:///x", nil, false},
		{"not a url", strict, "hooks", nil, false},
		{"javascript scheme", strict, "javascript:alert(1)", nil, false},
		{"unknown event", strict, "https://hooks.example.com/x", []string{"job.exploded"}, false},
		{"known events", strict, "https://hooks.example.com/x", []string{"job.dead", "job.failed"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ep, err := tc.store.Create(ctx, "t-"+strings.ReplaceAll(tc.name, " ", "-"), tc.url, tc.events)
			if tc.ok != (err == nil) {
				t.Fatalf("err = %v, want ok=%v", err, tc.ok)
			}
			if err != nil && !errors.Is(err, outbox.ErrInvalid) {
				t.Errorf("err = %v, want ErrInvalid", err)
			}
			if err == nil && !strings.HasPrefix(ep.Secret, "whsec_") {
				t.Errorf("secret %q missing", ep.Secret)
			}
		})
	}
}

func TestSecretIsShownOnlyAtCreationAndTenantsAreIsolated(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	ep := e.endpoint(t, tenant, "http://example.test/")
	if ep.Secret == "" {
		t.Fatal("no secret at creation")
	}
	got, err := e.hooks.Get(ctx, tenant, ep.ID)
	if err != nil || got.Secret != "" {
		t.Fatalf("Get: secret=%q err=%v, want no secret", got.Secret, err)
	}
	list, _ := e.hooks.List(ctx, tenant)
	if len(list) != 1 || list[0].Secret != "" {
		t.Fatalf("List = %+v", list)
	}
	for name, fn := range map[string]func() error{
		"get":      func() error { _, err := e.hooks.Get(ctx, "intruder", ep.ID); return err },
		"enable":   func() error { _, err := e.hooks.SetEnabled(ctx, "intruder", ep.ID, false); return err },
		"delete":   func() error { return e.hooks.Delete(ctx, "intruder", ep.ID) },
		"deliver":  func() error { _, err := e.hooks.Deliveries(ctx, "intruder", ep.ID, "", 10); return err },
		"redrive":  func() error { _, err := e.hooks.Redrive(ctx, "intruder", ep.ID); return err },
		"bad id":   func() error { _, err := e.hooks.Get(ctx, tenant, "not-a-uuid"); return err },
		"no match": func() error { return e.hooks.Delete(ctx, tenant, "00000000-0000-0000-0000-000000000000") },
	} {
		if err := fn(); !errors.Is(err, outbox.ErrNotFound) {
			t.Errorf("%s: err = %v, want ErrNotFound", name, err)
		}
	}
	if list, _ := e.hooks.List(ctx, "intruder"); len(list) != 0 {
		t.Errorf("another tenant lists %d endpoints", len(list))
	}
}

func TestEndpointCap(t *testing.T) {
	e := newEnv(t)
	for i := 0; i < outbox.MaxEndpoints; i++ {
		e.endpoint(t, tenant, "http://example.test/")
	}
	if _, err := e.hooks.Create(context.Background(), tenant, "http://example.test/", nil); !errors.Is(err, outbox.ErrLimit) {
		t.Fatalf("err = %v, want ErrLimit", err)
	}
	if _, err := e.hooks.Create(context.Background(), "someone-else", "http://example.test/", nil); err != nil {
		t.Fatalf("another tenant must not be affected: %v", err)
	}
}

// ---- reading side: the relay ----

func fastRelay(e env, cfg func(*outbox.Config)) *outbox.Relay {
	c := outbox.DefaultConfig()
	c.AllowPrivate = true // the receivers are httptest servers on 127.0.0.1
	c.Poll = 5 * time.Millisecond
	c.Backoff = job.Backoff{Base: time.Millisecond, Cap: time.Millisecond}
	c.Timeout = 2 * time.Second
	c.Lease = 5 * time.Second
	if cfg != nil {
		cfg(&c)
	}
	return outbox.NewRelay(e.pool, c, quiet(), nil)
}

func finishJobs(t *testing.T, e env, n int) {
	t.Helper()
	ctx := context.Background()
	for i := 0; i < n; i++ {
		if _, _, err := e.jobs.Enqueue(ctx, job.NewJob{TenantID: tenant, Type: "t", EmitEvents: true}); err != nil {
			t.Fatal(err)
		}
	}
	for done := 0; done < n; {
		got, err := e.jobs.Claim(ctx, job.DefaultQueue, "w1", 100, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		refs := make([]job.Ref, len(got))
		for i, j := range got {
			refs[i] = j.Ref()
		}
		if _, err := e.jobs.CompleteBatch(ctx, refs); err != nil {
			t.Fatal(err)
		}
		done += len(got)
	}
}

func statusCounts(t *testing.T, e env) map[string]int {
	t.Helper()
	out := map[string]int{}
	for _, r := range e.rows(t) {
		out[r.Status]++
	}
	return out
}

func TestRelayDeliversSignedEventAndRecordsIt(t *testing.T) {
	e := newEnv(t)
	var gotBody []byte
	var hdr http.Header
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotBody, _ = io.ReadAll(r.Body)
		hdr = r.Header.Clone()
	}))
	defer srv.Close()
	ep := e.endpoint(t, tenant, srv.URL)
	finishJobs(t, e, 1)

	if n, err := fastRelay(e, nil).Once(context.Background()); err != nil || n != 1 {
		t.Fatalf("Once = %d, %v", n, err)
	}
	if c := statusCounts(t, e); c["delivered"] != 1 || len(c) != 1 {
		t.Fatalf("statuses = %v, want one delivered", c)
	}
	if err := outbox.Verify(ep.Secret, hdr.Get("X-Webhook-Signature"), gotBody, time.Now(), time.Minute); err != nil {
		t.Errorf("signature does not verify with the endpoint's secret: %v", err)
	}
	if err := outbox.Verify("whsec_wrong", hdr.Get("X-Webhook-Signature"), gotBody, time.Now(), time.Minute); err == nil {
		t.Error("signature verified with the wrong secret")
	}
	r := e.rows(t)[0]
	if hdr.Get("X-Webhook-Id") != r.EventID || hdr.Get("X-Webhook-Event") != "job.succeeded" || hdr.Get("X-Webhook-Attempt") != "1" {
		t.Errorf("headers = %v", hdr)
	}
	var p struct{ ID string }
	_ = json.Unmarshal(gotBody, &p)
	if p.ID != r.EventID {
		t.Errorf("body id %q != event id %q", p.ID, r.EventID)
	}
	// Nothing left to do.
	if n, _ := fastRelay(e, nil).Once(context.Background()); n != 0 {
		t.Errorf("second Once handled %d rows", n)
	}
}

func TestRelayRetriesThenDeadLettersAndRedriveRecovers(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	var hits atomic.Int32
	var healthy atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if !healthy.Load() {
			http.Error(w, "boom\nsecond line", http.StatusInternalServerError)
		}
	}))
	defer srv.Close()
	ep := e.endpoint(t, tenant, srv.URL)
	finishJobs(t, e, 1)
	relay := fastRelay(e, func(c *outbox.Config) { c.MaxAttempts = 3 })

	for i := 0; i < 3; i++ {
		time.Sleep(10 * time.Millisecond) // the 1 ms backoff
		if n, err := relay.Once(ctx); err != nil || n != 1 {
			t.Fatalf("attempt %d: Once = %d, %v", i+1, n, err)
		}
	}
	if hits.Load() != 3 {
		t.Fatalf("endpoint was hit %d times, want 3", hits.Load())
	}
	if c := statusCounts(t, e); c["dead"] != 1 {
		t.Fatalf("statuses = %v, want one dead after 3 attempts", c)
	}
	if n, _ := relay.Once(ctx); n != 0 {
		t.Fatalf("a dead row was claimed again (%d)", n)
	}
	ds, err := e.hooks.Deliveries(ctx, tenant, ep.ID, "dead", 10)
	if err != nil || len(ds) != 1 || ds[0].Attempts != 3 || ds[0].LastError == nil || !strings.Contains(*ds[0].LastError, "HTTP 500 boom second line") {
		t.Fatalf("deliveries = %+v, err %v", ds, err)
	}

	healthy.Store(true) // the receiver is fixed; the operator redrives
	if n, err := e.hooks.Redrive(ctx, tenant, ep.ID); err != nil || n != 1 {
		t.Fatalf("Redrive = %d, %v", n, err)
	}
	if n, err := relay.Once(ctx); err != nil || n != 1 {
		t.Fatalf("after redrive: Once = %d, %v", n, err)
	}
	if c := statusCounts(t, e); c["delivered"] != 1 || len(c) != 1 {
		t.Fatalf("statuses = %v, want delivered", c)
	}
}

// The relay needs no reaper: claiming pushes next_attempt_at out by the lease, so a relay that dies mid-delivery
// leaves a row that simply becomes due again.
func TestRowOfACrashedRelayIsRedelivered(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }))
	defer srv.Close()
	e.endpoint(t, tenant, srv.URL)
	finishJobs(t, e, 1)

	// "Relay 1" claims the row and dies before delivering: simulate by taking the lease with the same SQL.
	if _, err := e.pool.Exec(ctx, `UPDATE outbox SET attempts = attempts + 1, next_attempt_at = now() + interval '300 milliseconds'`); err != nil {
		t.Fatal(err)
	}
	relay := fastRelay(e, nil)
	if n, _ := relay.Once(ctx); n != 0 {
		t.Fatalf("a leased row was claimed while its lease was running (%d)", n)
	}
	time.Sleep(400 * time.Millisecond)
	if n, err := relay.Once(ctx); err != nil || n != 1 {
		t.Fatalf("after the lease expired: Once = %d, %v", n, err)
	}
	if hits.Load() != 1 {
		t.Fatalf("hits = %d", hits.Load())
	}
	var attempts int
	_ = e.pool.QueryRow(ctx, `SELECT attempts FROM outbox`).Scan(&attempts)
	if attempts != 2 {
		t.Errorf("attempts = %d, want 2: the crashed claim must have spent one", attempts)
	}
}

// A slow attempt whose lease expired is superseded by a second relay that is still working on the row. When the
// stale attempt finally FAILS, that failure must not touch the row (it is fenced on attempts): otherwise it would
// reschedule or dead-letter a row the newer attempt owns. The newer attempt's success is then recorded normally.
func TestStaleFailureDoesNotDisturbANewerAttempt(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	release1, release2 := make(chan struct{}), make(chan struct{})
	var once1, once2 sync.Once
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			<-release1 // attempt 1 hangs, then answers 500
			http.Error(w, "late failure", http.StatusInternalServerError)
			return
		}
		<-release2 // attempt 2 hangs, then succeeds
	}))
	defer srv.Close()
	// Deferred AFTER srv.Close so they run BEFORE it (LIFO): a failed assertion must not leave handlers blocked,
	// or srv.Close would wait for them forever.
	defer once1.Do(func() { close(release1) })
	defer once2.Do(func() { close(release2) })
	e.endpoint(t, tenant, srv.URL)
	finishJobs(t, e, 1)

	long := func(c *outbox.Config) { c.Timeout = 10 * time.Second; c.Lease = 20 * time.Second }
	var wg sync.WaitGroup
	start := func(r *outbox.Relay) {
		wg.Add(1)
		go func() { defer wg.Done(); _, _ = r.Once(ctx) }()
	}
	waitFor := func(what string, cond func() bool) {
		t.Helper()
		for i := 0; i < 500 && !cond(); i++ {
			time.Sleep(10 * time.Millisecond)
		}
		if !cond() {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
	start(fastRelay(e, long))
	waitFor("attempt 1 to reach the receiver", func() bool { return calls.Load() == 1 })
	// The lease runs out (as if relay 1 had stalled), and relay 2 takes the row.
	if _, err := e.pool.Exec(ctx, `UPDATE outbox SET next_attempt_at = now()`); err != nil {
		t.Fatal(err)
	}
	start(fastRelay(e, long))
	waitFor("attempt 2 to reach the receiver", func() bool { return calls.Load() == 2 })

	once1.Do(func() { close(release1) }) // attempt 1 fails with 500 and tries to record it, while attempt 2 is still in flight
	time.Sleep(300 * time.Millisecond)
	var lastErr *string
	var attempts int
	var status string
	if err := e.pool.QueryRow(ctx, `SELECT status, attempts, last_error FROM outbox`).Scan(&status, &attempts, &lastErr); err != nil {
		t.Fatal(err)
	}
	if status != "pending" || attempts != 2 || lastErr != nil {
		t.Fatalf("after the stale failure: status=%s attempts=%d last_error=%v; the stale attempt must not touch the row", status, attempts, lastErr)
	}
	once2.Do(func() { close(release2) }) // attempt 2 succeeds
	wg.Wait()
	if c := statusCounts(t, e); c["delivered"] != 1 || len(c) != 1 {
		t.Fatalf("statuses = %v, want delivered", c)
	}
}

// SKIP LOCKED gives every relay its own rows: with three relays racing over 300 events, each event is delivered
// exactly once on the happy path.
func TestConcurrentRelaysDeliverEachEventOnce(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	var mu sync.Mutex
	seen := map[string]int{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen[r.Header.Get("X-Webhook-Id")]++
		mu.Unlock()
	}))
	defer srv.Close()
	e.endpoint(t, tenant, srv.URL)
	const n = 300
	finishJobs(t, e, n)

	var wg sync.WaitGroup
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := fastRelay(e, func(c *outbox.Config) { c.Batch = 10 })
			for {
				got, err := r.Once(ctx)
				if err != nil || got == 0 {
					return
				}
			}
		}()
	}
	wg.Wait()
	if c := statusCounts(t, e); c["delivered"] != n || len(c) != 1 {
		t.Fatalf("statuses = %v, want %d delivered", c, n)
	}
	for id, hits := range seen {
		if hits != 1 {
			t.Errorf("event %s delivered %d times", id, hits)
		}
	}
	if len(seen) != n {
		t.Errorf("receiver saw %d distinct events, want %d", len(seen), n)
	}
}

// One endpoint that hangs delays another by at most its HTTP timeout, not forever. The relay has no per-endpoint
// concurrency cap, so a hung receiver CAN occupy delivery slots, but each of its rows holds a slot for one timeout
// and is then rescheduled behind the older rows that are due (ORDER BY next_attempt_at), so the healthy endpoint's
// backlog drains in the gaps. The bound is the point of this test; the limit is documented in DESIGN.md section 23.
func TestHungEndpointDelaysOthersByAtMostItsTimeout(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	e := newEnv(t)
	hang := make(chan struct{})
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-hang }))
	defer slow.Close()
	defer close(hang)
	var fastHits atomic.Int32
	quick := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fastHits.Add(1) }))
	defer quick.Close()
	e.endpoint(t, tenant, slow.URL)
	e.endpoint(t, tenant, quick.URL)
	finishJobs(t, e, 20)

	done := make(chan struct{})
	go func() {
		defer close(done)
		fastRelay(e, func(c *outbox.Config) {
			c.Concurrency = 8
			c.Timeout = 300 * time.Millisecond
			c.Lease = 2 * time.Second
			c.Backoff = job.Backoff{Base: 2 * time.Second, Cap: 2 * time.Second}
		}).Run(ctx)
	}()
	deadline := time.Now().Add(5 * time.Second)
	for fastHits.Load() < 20 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	got := fastHits.Load()
	cancel()
	<-done
	if got != 20 {
		t.Fatalf("the healthy endpoint received %d of 20 events within 5s while the other hung", got)
	}
}

// Regression: Run used to sleep a whole poll interval whenever every delivery slot was busy, so a relay delivered one
// batch per poll. A relay with a one-hour poll, 4 slots and 60 queued events must still drain them (each delivery
// takes 20 ms, so the slots are busy when the loop comes round); it may only sleep when the claim comes back short.
func TestRunKeepsSlotsBusyWhileWorkIsQueued(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	e := newEnv(t)
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		time.Sleep(20 * time.Millisecond)
		hits.Add(1)
	}))
	defer srv.Close()
	e.endpoint(t, tenant, srv.URL)
	finishJobs(t, e, 60)

	done := make(chan struct{})
	go func() {
		defer close(done)
		fastRelay(e, func(c *outbox.Config) { c.Concurrency = 4; c.Batch = 4; c.Poll = time.Hour }).Run(ctx)
	}()
	deadline := time.Now().Add(10 * time.Second)
	for hits.Load() < 60 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	got := hits.Load()
	cancel()
	<-done
	if got != 60 {
		t.Fatalf("delivered %d of 60 with a one-hour poll: the relay slept while work was queued", got)
	}
}

// ---- SSRF ----

func TestRelayRefusesPrivateAddressesAndRedirects(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }))
	defer srv.Close()
	e.endpoint(t, tenant, srv.URL) // a 127.0.0.1 address
	finishJobs(t, e, 1)

	strict := fastRelay(e, func(c *outbox.Config) { c.AllowPrivate = false })
	if n, err := strict.Once(ctx); err != nil || n != 1 {
		t.Fatalf("Once = %d, %v", n, err)
	}
	if hits.Load() != 0 {
		t.Fatalf("the loopback receiver was reached %d times with AllowPrivate=false", hits.Load())
	}
	var lastErr string
	_ = e.pool.QueryRow(ctx, `SELECT last_error FROM outbox`).Scan(&lastErr)
	if !strings.Contains(lastErr, "not allowed") {
		t.Errorf("last_error = %q, want the blocked-address reason", lastErr)
	}

	// A redirect to an internal address must not be followed even in development mode.
	e2 := newEnv(t)
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }))
	defer target.Close()
	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusFound)
	}))
	defer redirector.Close()
	e2.endpoint(t, tenant, redirector.URL)
	finishJobs(t, e2, 1)
	if n, err := fastRelay(e2, nil).Once(ctx); err != nil || n != 1 {
		t.Fatalf("Once = %d, %v", n, err)
	}
	if hits.Load() != 0 {
		t.Fatalf("the redirect target was reached (%d hits)", hits.Load())
	}
	if c := statusCounts(t, e2); c["pending"] != 1 {
		t.Errorf("statuses = %v: a 302 is a failure and must be retried", c)
	}
}

func TestSignatureVerification(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	body := []byte(`{"id":"x"}`)
	sig := outbox.Sign("whsec_k", now, body)
	for _, tc := range []struct {
		name   string
		secret string
		header string
		body   []byte
		at     time.Time
		ok     bool
	}{
		{"valid", "whsec_k", sig, body, now, true},
		{"within tolerance", "whsec_k", sig, body, now.Add(4 * time.Minute), true},
		{"replayed later", "whsec_k", sig, body, now.Add(10 * time.Minute), false},
		{"from the future", "whsec_k", sig, body, now.Add(-10 * time.Minute), false},
		{"tampered body", "whsec_k", sig, []byte(`{"id":"y"}`), now, false},
		{"wrong secret", "whsec_other", sig, body, now, false},
		{"timestamp swapped", "whsec_k", strings.Replace(sig, "t=1800000000", "t=1800000001", 1), body, now, false},
		{"malformed", "whsec_k", "garbage", body, now, false},
		{"empty", "whsec_k", "", body, now, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := outbox.Verify(tc.secret, tc.header, tc.body, tc.at, 5*time.Minute)
			if (err == nil) != tc.ok {
				t.Fatalf("Verify err = %v, want ok=%v", err, tc.ok)
			}
		})
	}
}

func TestRetentionSweepRemovesOldFinishedRowsOnly(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	e := newEnv(t)
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer srv.Close()
	e.endpoint(t, tenant, srv.URL)
	finishJobs(t, e, 3)
	// Row 1 delivered long ago, row 2 delivered just now, row 3 still pending (and old).
	if _, err := e.pool.Exec(ctx, `
		UPDATE outbox SET status = 'delivered', finished_at = now() - interval '30 days' WHERE id = (SELECT min(id) FROM outbox);
		UPDATE outbox SET status = 'delivered', finished_at = now() WHERE id = (SELECT min(id) FROM outbox WHERE status = 'pending');
		UPDATE outbox SET created_at = now() - interval '30 days' WHERE status = 'pending'`); err != nil {
		t.Fatal(err)
	}
	relay := fastRelay(e, func(c *outbox.Config) { c.Retention = 24 * time.Hour; c.Poll = time.Hour })
	go func() { time.Sleep(300 * time.Millisecond); cancel() }()
	relay.Run(ctx) // the sweep runs first, then it delivers the pending row, then stops
	got := statusCounts(t, e)
	if got["delivered"] != 2 || len(e.rows(t)) != 2 {
		t.Fatalf("rows left = %v, want the 30-day-old delivered row gone and the other two kept", got)
	}
}

func TestDepthReportsRelayLag(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	e.endpoint(t, tenant, "http://example.test/")
	finishJobs(t, e, 2)
	if _, err := e.pool.Exec(ctx, `UPDATE outbox SET next_attempt_at = now() - interval '90 seconds' WHERE id = (SELECT min(id) FROM outbox);
		UPDATE outbox SET status = 'dead', finished_at = now() WHERE id = (SELECT max(id) FROM outbox)`); err != nil {
		t.Fatal(err)
	}
	d, err := e.hooks.Depth(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if d.Pending != 1 || d.Dead != 1 || d.OldestDue < 89*time.Second || d.OldestDue > 120*time.Second {
		t.Fatalf("Depth = %+v, want 1 pending, 1 dead, oldest due about 90s", d)
	}
}
