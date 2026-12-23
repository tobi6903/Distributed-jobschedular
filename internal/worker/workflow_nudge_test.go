package worker

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/vasistamagam/distributed-jobscheduler/internal/job"
)

// releaseStore is a fake store that also records NotifyReleased calls.
type releaseStore struct {
	*fakeStore
	mu       sync.Mutex
	released []string
}

func (r *releaseStore) NotifyReleased(_ context.Context, parentID string) {
	r.mu.Lock()
	r.released = append(r.released, parentID)
	r.mu.Unlock()
}

func (r *releaseStore) notified() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.released...)
}

func wfJob(id string) job.Job {
	wf := "wf-1"
	return job.Job{ID: id, Type: "t", WorkflowID: &wf}
}

// runChain starts a worker whose poll is 30 s: the handler of the first job makes a second job claimable, as a
// workflow's trigger does when it releases the next step. How quickly the second runs shows whether anything woke
// the idle worker.
func runChain(t *testing.T, first job.Job) (*releaseStore, func() error) {
	t.Helper()
	fs := newFake(first)
	rs := &releaseStore{fakeStore: fs}
	cfg := testCfg()
	cfg.PollInterval = 30 * time.Second
	h := func(_ context.Context, j job.Job) error {
		if j.ID == first.ID {
			addJob(fs, "second")
		}
		return nil
	}
	w := New(rs, reg(t, "t", h), cfg, quiet())
	return rs, start(t, w)
}

// Finishing a workflow step makes the worker look again at once: the released step runs in milliseconds, not after
// the 30 s poll. Without this every hop of a workflow would cost a poll interval.
func TestWorkflowStepSuccessNudgesTheIdleWorker(t *testing.T) {
	rs, stop := runChain(t, wfJob("first"))
	defer func() { _ = stop() }()
	begin := time.Now()
	waitFor(t, "the released step to run", func() bool { return rs.completedCount() == 2 })
	if d := time.Since(begin); d > 2*time.Second {
		t.Fatalf("the released step ran after %v: the idle worker was not woken", d)
	}
	if got := rs.notified(); len(got) != 1 || got[0] != "first" {
		t.Fatalf("NotifyReleased calls = %v, want one for the finished step", got)
	}
}

// The control: a job outside a workflow does not nudge, so the same setup leaves the second job waiting for the
// poll. This proves the nudge, not something else, is what made the test above fast.
func TestPlainJobDoesNotNudge(t *testing.T) {
	rs, stop := runChain(t, job.Job{ID: "first", Type: "t"})
	defer func() { _ = stop() }()
	waitFor(t, "the first job", func() bool { return rs.completedCount() == 1 })
	time.Sleep(500 * time.Millisecond)
	if n := rs.completedCount(); n != 1 {
		t.Fatalf("%d jobs completed: a plain job woke the worker", n)
	}
	if got := rs.notified(); len(got) != 0 {
		t.Fatalf("NotifyReleased called for a plain job: %v", got)
	}
}

// A step that fails releases nothing, so it must not nudge or announce anything.
func TestFailedStepDoesNotAnnounceRelease(t *testing.T) {
	fs := newFake(wfJob("first"))
	rs := &releaseStore{fakeStore: fs}
	cfg := testCfg()
	cfg.PollInterval = 30 * time.Second
	w := New(rs, reg(t, "t", func(context.Context, job.Job) error { return Permanent(context.DeadlineExceeded) }), cfg, quiet())
	stop := start(t, w)
	defer func() { _ = stop() }()
	waitFor(t, "the failure to be recorded", func() bool { return rs.finalised() == 1 })
	if got := rs.notified(); len(got) != 0 {
		t.Fatalf("a failed step announced a release: %v", got)
	}
}
