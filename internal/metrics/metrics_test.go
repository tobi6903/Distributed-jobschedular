package metrics

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/vasistamagam/distributed-jobscheduler/internal/job"
	"github.com/vasistamagam/distributed-jobscheduler/internal/outbox"
	"github.com/vasistamagam/distributed-jobscheduler/internal/queue"
)

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

type fakeSource struct {
	rows  []queue.DepthRow
	ages  map[string]time.Duration
	err   error
	calls atomic.Int32
}

func (f *fakeSource) Depth(context.Context) ([]queue.DepthRow, error) {
	f.calls.Add(1)
	return f.rows, f.err
}
func (f *fakeSource) OldestReady(context.Context) (map[string]time.Duration, error) {
	return f.ages, f.err
}

func TestWorkerObserver(t *testing.T) {
	m := New()
	o := m.WorkerObserver()
	o.Claimed("default", 3, []time.Duration{10 * time.Millisecond, time.Second, 5 * time.Second})
	o.Finished("default", "email", "succeeded", 200*time.Millisecond)
	o.Finished("default", "email", "retry", 300*time.Millisecond)
	o.Finished("default", "email", "retry", 300*time.Millisecond)
	o.Finished("default", "email", "dead", 300*time.Millisecond)
	o.Reaped(2, 1)
	o.Deleted(7)

	if got := testutil.ToFloat64(m.claimed.WithLabelValues("default")); got != 3 {
		t.Errorf("claimed=%v", got)
	}
	if got := testutil.ToFloat64(m.retries.WithLabelValues("default", "email")); got != 2 {
		t.Errorf("retries=%v want 2 (only outcome=retry counts)", got)
	}
	if got := testutil.ToFloat64(m.reaped.WithLabelValues("dead")); got != 1 {
		t.Errorf("reaped dead=%v", got)
	}
	if got := testutil.ToFloat64(m.deleted); got != 7 {
		t.Errorf("deleted=%v", got)
	}
	if n := testutil.CollectAndCount(m.pickup); n != 1 {
		t.Errorf("pickup series=%d", n)
	}
	if n := testutil.CollectAndCount(m.duration); n != 3 {
		t.Errorf("duration series=%d (one per outcome)", n)
	}
}

// Series the worker will use are created at zero at startup, so rate() sees the very first claims instead of
// missing everything before the first scrape.
func TestPrimeCreatesWorkerSeriesAtZero(t *testing.T) {
	m := New()
	m.WorkerObserver().Prime([]string{"default", "emails"}, []string{"noop", "sleep"})
	if n := testutil.CollectAndCount(m.claimed); n != 2 {
		t.Errorf("claimed series = %d, want one per queue (2)", n)
	}
	if n := testutil.CollectAndCount(m.claimPolls); n != 4 {
		t.Errorf("claim_polls series = %d, want hit and empty per queue (4)", n)
	}
	if n := testutil.CollectAndCount(m.duration); n != 4 {
		t.Errorf("duration series = %d, want queue x type, succeeded only (4)", n)
	}
	if got := testutil.ToFloat64(m.claimed.WithLabelValues("emails")); got != 0 {
		t.Errorf("primed counter = %v, want 0", got)
	}
	// Unprimed outcomes stay lazy: priming must not multiply cardinality by every outcome.
	m.WorkerObserver().Finished("default", "noop", "dead", time.Second)
	if n := testutil.CollectAndCount(m.duration); n != 5 {
		t.Errorf("duration series after one dead job = %d, want 5", n)
	}
}

func TestCompleteBatchSizeHistogram(t *testing.T) {
	m := New()
	o := m.WorkerObserver()
	o.CompleteBatch(1)
	o.CompleteBatch(16)
	mfs, err := m.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range mfs {
		if mf.GetName() == "jobscheduler_complete_batch_size" {
			h := mf.GetMetric()[0].GetHistogram()
			if h.GetSampleCount() != 2 || h.GetSampleSum() != 17 {
				t.Fatalf("count=%d sum=%v, want 2 and 17", h.GetSampleCount(), h.GetSampleSum())
			}
			return
		}
	}
	t.Fatal("jobscheduler_complete_batch_size is not registered")
}

func TestAPIObserverBoundsCardinality(t *testing.T) {
	m := New()
	o := m.APIObserver()
	for _, code := range []int{200, 201, 204, 400, 404, 409, 500, 503} {
		o.Request("GET /jobs/{id}", "GET", code, time.Millisecond)
	}
	o.JobSubmitted("default", true)
	o.JobSubmitted("default", false)
	// 2xx, 4xx, 5xx only: status codes are bucketed into classes.
	if n := testutil.CollectAndCount(m.httpRequests); n != 3 {
		t.Fatalf("series=%d, want 3 status classes", n)
	}
	if got := testutil.ToFloat64(m.httpRequests.WithLabelValues("GET /jobs/{id}", "GET", "4xx")); got != 3 {
		t.Fatalf("4xx=%v", got)
	}
	if n := testutil.CollectAndCount(m.submitted); n != 2 {
		t.Fatalf("submitted series=%d", n)
	}
	o.JobRejected("default", "backlog_full")
	o.JobRejected("default", "backlog_full")
	if got := testutil.ToFloat64(m.rejected.WithLabelValues("default", "backlog_full")); got != 2 {
		t.Fatalf("rejected=%v want 2", got)
	}
}

func TestSchedulerObserver(t *testing.T) {
	m := New()
	o := m.SchedulerObserver()
	o.Leader(true)
	if testutil.ToFloat64(m.isLeader) != 1 {
		t.Fatal("leader gauge should be 1")
	}
	o.Leader(false)
	if testutil.ToFloat64(m.isLeader) != 0 {
		t.Fatal("leader gauge should be 0")
	}
	o.Fired(5, 2)
	if testutil.ToFloat64(m.schedFires.WithLabelValues("created")) != 5 ||
		testutil.ToFloat64(m.schedFires.WithLabelValues("duplicate_prevented")) != 2 {
		t.Fatal("fire counters wrong")
	}
}

func TestQueueCollectorEmitsZerosAndCaches(t *testing.T) {
	src := &fakeSource{
		rows: []queue.DepthRow{
			{Queue: "default", Status: job.StatusPending, Count: 7},
			{Queue: "default", Status: job.StatusDead, Count: 2},
			{Queue: "emails", Status: job.StatusRunning, Count: 1},
		},
		ages: map[string]time.Duration{"default": 42 * time.Second},
	}
	c := NewQueueCollector(src, quiet(), time.Hour, nil)

	// 2 queues x (5 depth statuses + dlq + oldest) = 14 series; missing statuses are zeros.
	if n := testutil.CollectAndCount(c); n != 14 {
		t.Fatalf("series=%d want 14", n)
	}
	expected := `
# HELP jobscheduler_dlq_size Jobs in the dead-letter state.
# TYPE jobscheduler_dlq_size gauge
jobscheduler_dlq_size{queue="default"} 2
jobscheduler_dlq_size{queue="emails"} 0
`
	if err := testutil.CollectAndCompare(c, strings.NewReader(expected), "jobscheduler_dlq_size"); err != nil {
		t.Fatal(err)
	}
	if got := src.calls.Load(); got != 1 {
		t.Fatalf("DB queried %d times for two scrapes, want 1 (cached)", got)
	}

	// A drained queue keeps reporting zero instead of disappearing.
	src2 := &fakeSource{}
	c2 := NewQueueCollector(src2, quiet(), 0, nil)
	if n := testutil.CollectAndCount(c2); n != 7 {
		t.Fatalf("empty database should still export the default queue: series=%d", n)
	}
}

func TestQueueCollectorDisabledAndErrors(t *testing.T) {
	src := &fakeSource{rows: []queue.DepthRow{{Queue: "default", Status: job.StatusPending, Count: 1}}}
	off := NewQueueCollector(src, quiet(), 0, func() bool { return false })
	if n := testutil.CollectAndCount(off); n != 0 || src.calls.Load() != 0 {
		t.Fatalf("a non-leader must export nothing and not query: series=%d calls=%d", n, src.calls.Load())
	}
	bad := NewQueueCollector(&fakeSource{err: errors.New("db down")}, quiet(), 0, nil)
	if n := testutil.CollectAndCount(bad); n != 0 {
		t.Fatalf("never-successful query must export nothing, got %d series", n)
	}
}

func TestStatusClass(t *testing.T) {
	for code, want := range map[int]string{200: "2xx", 302: "3xx", 404: "4xx", 503: "5xx"} {
		if got := statusClass(code); got != want {
			t.Errorf("statusClass(%d)=%s want %s", code, got, want)
		}
	}
}

// Regression: a counter that only comes into existence at its first increment hides that first event from
// rate() and increase(). The fixed-label counters must exist (at zero) before anything happens; this once let
// the first crash recovery on a worker go unseen by the WorkerCrashesDetected alert.
func TestFixedLabelCountersExistAtZero(t *testing.T) {
	m := New()
	if n := testutil.CollectAndCount(m.reaped); n != 2 {
		t.Fatalf("jobs_reaped_total should expose retried and dead at 0 from startup, got %d series", n)
	}
	if n := testutil.CollectAndCount(m.schedFires); n != 2 {
		t.Fatalf("scheduler_fires_total should expose created and duplicate_prevented at 0, got %d series", n)
	}
	if got := testutil.ToFloat64(m.reaped.WithLabelValues("retried")); got != 0 {
		t.Fatalf("starts at %v, want 0", got)
	}
}

// The notify series exist at zero before anything happens, and the listener gauge follows the connection.
func TestNotifyMetrics(t *testing.T) {
	m := New()
	m.WorkerObserver().ClaimPoll("default", 0)
	m.WorkerObserver().ClaimPoll("default", 0)
	m.WorkerObserver().ClaimPoll("default", 3)
	if testutil.ToFloat64(m.claimPolls.WithLabelValues("default", "empty")) != 2 || testutil.ToFloat64(m.claimPolls.WithLabelValues("default", "hit")) != 1 {
		t.Fatal("claim polls miscounted: want 2 empty, 1 hit")
	}
	if n := testutil.CollectAndCount(m.wakeups); n != 2 {
		t.Fatalf("wakeups series = %d, want claimed and empty at 0", n)
	}
	if n := testutil.CollectAndCount(m.notifySent); n != 2 {
		t.Fatalf("notifications_sent series = %d, want ok and error at 0", n)
	}
	o := m.WorkerObserver()
	o.Wakeup(true)
	o.Wakeup(false)
	o.Wakeup(false)
	if got := testutil.ToFloat64(m.wakeups.WithLabelValues("empty")); got != 2 {
		t.Fatalf("empty wakeups = %v, want 2", got)
	}
	if got := testutil.ToFloat64(m.wakeups.WithLabelValues("claimed")); got != 1 {
		t.Fatalf("claimed wakeups = %v, want 1", got)
	}
	m.ListenerUp(true)
	if testutil.ToFloat64(m.listenerUp) != 1 {
		t.Fatal("listener gauge should be 1 while connected")
	}
	m.ListenerUp(false)
	if testutil.ToFloat64(m.listenerUp) != 0 {
		t.Fatal("listener gauge should be 0 when disconnected")
	}
	m.NotifySent(true)
	m.NotifySent(false)
	if testutil.ToFloat64(m.notifySent.WithLabelValues("ok")) != 1 || testutil.ToFloat64(m.notifySent.WithLabelValues("error")) != 1 {
		t.Fatal("notification outcomes miscounted")
	}
}

func TestWorkflowMetrics(t *testing.T) {
	m := New()
	if n := testutil.CollectAndCount(m.workflows); n != 2 {
		t.Fatalf("workflows_submitted series = %d, want created true and false at 0", n)
	}
	o := m.APIObserver()
	o.WorkflowSubmitted(true, 12)
	o.WorkflowSubmitted(true, 3)
	o.WorkflowSubmitted(false, 12) // an idempotent retry: counted, but its size is not a new workflow
	if testutil.ToFloat64(m.workflows.WithLabelValues("true")) != 2 || testutil.ToFloat64(m.workflows.WithLabelValues("false")) != 1 {
		t.Fatal("workflow submissions miscounted")
	}
	mfs, err := m.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range mfs {
		if mf.GetName() == "jobscheduler_workflow_steps" {
			h := mf.GetMetric()[0].GetHistogram()
			if h.GetSampleCount() != 2 || h.GetSampleSum() != 15 {
				t.Fatalf("workflow_steps count=%d sum=%v, want 2 and 15", h.GetSampleCount(), h.GetSampleSum())
			}
			return
		}
	}
	t.Fatal("jobscheduler_workflow_steps is not registered")
}

type fakeOutbox struct {
	d     outbox.Depth
	err   error
	calls int
}

func (f *fakeOutbox) Depth(context.Context) (outbox.Depth, error) { f.calls++; return f.d, f.err }

func TestOutboxMetrics(t *testing.T) {
	m := New()
	if n := testutil.CollectAndCount(m.outboxSent); n != 4 {
		t.Fatalf("outbox_deliveries_total series = %d, want ok, retry, dead and superseded at 0", n)
	}
	o := m.OutboxObserver()
	o.Delivered("ok", 20*time.Millisecond)
	o.Delivered("ok", 30*time.Millisecond)
	o.Delivered("dead", time.Second)
	o.Swept(7)
	if testutil.ToFloat64(m.outboxSent.WithLabelValues("ok")) != 2 || testutil.ToFloat64(m.outboxSent.WithLabelValues("dead")) != 1 ||
		testutil.ToFloat64(m.outboxSent.WithLabelValues("retry")) != 0 || testutil.ToFloat64(m.outboxSwept) != 7 {
		t.Fatal("delivery results or sweep miscounted")
	}
	if n := testutil.CollectAndCount(m.outboxTime); n != 1 {
		t.Fatalf("duration histogram series = %d", n)
	}
	o.AckBatch(12)
	o.AckBatch(1)
	if n, err := testutil.GatherAndCount(m.Registry, "jobscheduler_outbox_ack_batch_size"); err != nil || n != 1 {
		t.Fatalf("ack batch histogram: %d series, err %v", n, err)
	}
}

func TestOutboxCollector(t *testing.T) {
	src := &fakeOutbox{d: outbox.Depth{Pending: 5, Dead: 2, OldestDue: 90 * time.Second}}
	on := true
	c := NewOutboxCollector(src, slog.New(slog.NewTextHandler(io.Discard, nil)), time.Hour, func() bool { return on })
	reg := prometheus.NewRegistry()
	reg.MustRegister(c)
	if n := testutil.CollectAndCount(c); n != 3 {
		t.Fatalf("series = %d, want pending, dead and oldest-due", n)
	}
	got, err := testutil.GatherAndCount(reg, "jobscheduler_outbox_events", "jobscheduler_outbox_oldest_due_seconds")
	if err != nil || got != 3 || src.calls != 1 {
		t.Fatalf("gathered %d (err %v) with %d queries, want 3 series from one cached query", got, err, src.calls)
	}
	on = false
	if n := testutil.CollectAndCount(c); n != 0 {
		t.Fatalf("a non-leader exported %d series", n)
	}
	// A failing first query exports nothing rather than a false zero.
	bad := NewOutboxCollector(&fakeOutbox{err: errors.New("db down")}, slog.New(slog.NewTextHandler(io.Discard, nil)), time.Hour, nil)
	if n := testutil.CollectAndCount(bad); n != 0 {
		t.Fatalf("exported %d series without a successful query", n)
	}
}
