package queue_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/vasistamagam/distributed-jobscheduler/internal/job"
	"github.com/vasistamagam/distributed-jobscheduler/internal/queue"
	"github.com/vasistamagam/distributed-jobscheduler/internal/testdb"
)

func st(name string, deps ...string) job.StepSpec {
	return job.StepSpec{Name: name, Type: "t", DependsOn: deps, MaxAttempts: 3}
}

func wfSpec(steps ...job.StepSpec) job.WorkflowSpec {
	return job.WorkflowSpec{TenantID: "acme", Steps: steps}
}

func submit(t *testing.T, s *queue.Store, spec job.WorkflowSpec) queue.Workflow {
	t.Helper()
	wf, created, err := s.EnqueueWorkflow(context.Background(), spec)
	if err != nil || !created {
		t.Fatalf("EnqueueWorkflow: created=%v err=%v", created, err)
	}
	return wf
}

func statusOf(t *testing.T, s *queue.Store, wfID string) map[string]job.Status {
	t.Helper()
	wf, err := s.GetWorkflow(context.Background(), "acme", wfID)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]job.Status{}
	for _, st := range wf.Steps {
		out[st.Name] = st.Status
	}
	return out
}

func expect(t *testing.T, s *queue.Store, wfID string, want map[string]job.Status) {
	t.Helper()
	got := statusOf(t, s, wfID)
	for name, w := range want {
		if got[name] != w {
			t.Errorf("step %q is %q, want %q (all: %v)", name, got[name], w, got)
		}
	}
	assertInvariants(t, s, wfID)
}

// assertInvariants is the consistency check behind every scenario: for a WAITING step, pending_deps equals the
// number of parents that have not succeeded, and it is never zero (a step with every parent done must have been
// released). Anything else means a release was lost or double-counted.
func assertInvariants(t *testing.T, s *queue.Store, wfID string) {
	t.Helper()
	rows, err := s.Pool().Query(context.Background(), `
		SELECT j.step, j.pending_deps,
		       (SELECT count(*) FROM job_deps d JOIN jobs p ON p.id = d.parent_id WHERE d.child_id = j.id AND p.status <> 'succeeded')
		FROM jobs j WHERE j.workflow_id = $1 AND j.status = 'waiting'`, wfID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var step string
		var counter, truth int
		if err := rows.Scan(&step, &counter, &truth); err != nil {
			t.Fatal(err)
		}
		if counter != truth || counter == 0 {
			t.Errorf("INVARIANT: waiting step %q has pending_deps=%d but %d parents have not succeeded", step, counter, truth)
		}
	}
}

func claimN(t *testing.T, s *queue.Store, n int) []job.Job {
	t.Helper()
	js, err := s.Claim(context.Background(), job.DefaultQueue, "w1", n, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	return js
}

func names(js []job.Job) []string {
	var out []string
	for _, j := range js {
		if j.Step != nil {
			out = append(out, *j.Step)
		}
	}
	return out
}

func finish(t *testing.T, s *queue.Store, j job.Job) {
	t.Helper()
	if err := s.Complete(context.Background(), j.Ref()); err != nil {
		t.Fatalf("complete %v: %v", j.Step, err)
	}
}

// A chain runs strictly one step at a time: a waiting step is not claimable, and finishing a step releases
// exactly the next one.
func TestWorkflowChainReleasesOneStepAtATime(t *testing.T) {
	s := newStore(t)
	wf := submit(t, s, wfSpec(st("a"), st("b", "a"), st("c", "b")))
	expect(t, s, wf.ID, map[string]job.Status{"a": job.StatusPending, "b": job.StatusWaiting, "c": job.StatusWaiting})

	got := claimN(t, s, 10)
	if len(got) != 1 || *got[0].Step != "a" {
		t.Fatalf("only the root may be claimable, got %v", names(got))
	}
	if again := claimN(t, s, 10); len(again) != 0 {
		t.Fatalf("waiting steps were claimed: %v", names(again))
	}
	finish(t, s, got[0])
	expect(t, s, wf.ID, map[string]job.Status{"a": job.StatusSucceeded, "b": job.StatusPending, "c": job.StatusWaiting})

	b := claimN(t, s, 10)
	if len(b) != 1 || *b[0].Step != "b" {
		t.Fatalf("want b, got %v", names(b))
	}
	finish(t, s, b[0])
	c := claimN(t, s, 10)
	if len(c) != 1 || *c[0].Step != "c" {
		t.Fatalf("want c, got %v", names(c))
	}
	finish(t, s, c[0])
	wfNow, _ := s.GetWorkflow(context.Background(), "acme", wf.ID)
	if wfNow.Status != job.WorkflowSucceeded {
		t.Fatalf("workflow status = %s, want succeeded", wfNow.Status)
	}
}

// Released steps start with a fresh run_at: the time spent waiting for parents must not be reported as pickup latency
// (it would wreck the pickup SLO and oldest_ready_job_age).
func TestReleasedStepHasFreshRunAt(t *testing.T) {
	s := newStore(t)
	wf := submit(t, s, wfSpec(st("a"), st("b", "a")))
	a := claimN(t, s, 1)
	time.Sleep(700 * time.Millisecond) // a "runs" for a while
	finish(t, s, a[0])
	b := claimN(t, s, 1)
	if len(b) != 1 {
		t.Fatal("b not released")
	}
	if b[0].PickupLatency > 400*time.Millisecond {
		t.Fatalf("pickup latency of a released step = %v: the wait for its parent was counted", b[0].PickupLatency)
	}
	_ = wf
}

// Diamond: d needs BOTH b and c. It must not start after only one of them.
func TestWorkflowDiamondFanIn(t *testing.T) {
	s := newStore(t)
	wf := submit(t, s, wfSpec(st("a"), st("b", "a"), st("c", "a"), st("d", "b", "c")))
	finish(t, s, claimN(t, s, 1)[0]) // a
	expect(t, s, wf.ID, map[string]job.Status{"b": job.StatusPending, "c": job.StatusPending, "d": job.StatusWaiting})

	bc := claimN(t, s, 10)
	if len(bc) != 2 {
		t.Fatalf("b and c should both be claimable, got %v", names(bc))
	}
	finish(t, s, bc[0])
	expect(t, s, wf.ID, map[string]job.Status{"d": job.StatusWaiting})
	if got := claimN(t, s, 10); len(got) != 0 {
		t.Fatalf("d started after only one parent finished: %v", names(got))
	}
	finish(t, s, bc[1])
	expect(t, s, wf.ID, map[string]job.Status{"d": job.StatusPending})
	if got := claimN(t, s, 10); len(got) != 1 || *got[0].Step != "d" {
		t.Fatalf("d should be claimable once, got %v", names(got))
	}
}

// The race the counter exists for: many parents of one child finishing at the same instant, each in its own
// transaction. Exactly one of them must take the counter to zero, so the child is released exactly once, never
// twice and never zero times.
func TestConcurrentParentsReleaseTheChildExactlyOnce(t *testing.T) {
	const parents, rounds = 24, 6
	for round := 0; round < rounds; round++ {
		s := newStore(t)
		steps := []job.StepSpec{}
		var deps []string
		for i := 0; i < parents; i++ {
			n := fmt.Sprintf("p%d", i)
			steps = append(steps, st(n))
			deps = append(deps, n)
		}
		steps = append(steps, st("join", deps...))
		wf := submit(t, s, wfSpec(steps...))
		ps := claimN(t, s, parents)
		if len(ps) != parents {
			t.Fatalf("claimed %d parents", len(ps))
		}
		var wg sync.WaitGroup
		start := make(chan struct{})
		for _, p := range ps {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				if err := s.Complete(context.Background(), p.Ref()); err != nil {
					t.Errorf("complete: %v", err)
				}
			}()
		}
		close(start)
		wg.Wait()
		expect(t, s, wf.ID, map[string]job.Status{"join": job.StatusPending})
		var deps0 int
		_ = s.Pool().QueryRow(context.Background(), `SELECT pending_deps FROM jobs WHERE workflow_id=$1 AND step='join'`, wf.ID).Scan(&deps0)
		if deps0 != 0 {
			t.Fatalf("round %d: join has pending_deps=%d after all parents succeeded", round, deps0)
		}
		if got := claimN(t, s, 5); len(got) != 1 {
			t.Fatalf("round %d: join claimed %d times, want exactly 1", round, len(got))
		}
	}
}

// The batched completion path releases dependents too, including several parents of one child in ONE statement,
// and concurrent batches over overlapping children either succeed or are retried after a deadlock abort: nothing
// is lost or double-released.
func TestCompleteBatchReleasesDependents(t *testing.T) {
	s := newStore(t)
	wf := submit(t, s, wfSpec(st("a"), st("b"), st("c"), st("join", "a", "b", "c"), st("solo", "a")))
	js := claimN(t, s, 3) // a, b, c are the roots
	refs := make([]job.Ref, len(js))
	for i, j := range js {
		refs[i] = j.Ref()
	}
	ok, err := s.CompleteBatch(context.Background(), refs)
	if err != nil {
		t.Fatal(err)
	}
	for i, o := range ok {
		if !o {
			t.Fatalf("ref %d rejected", i)
		}
	}
	expect(t, s, wf.ID, map[string]job.Status{"join": job.StatusPending, "solo": job.StatusPending})
}

func isDeadlock(err error) bool {
	var pe *pgconn.PgError
	return errors.As(err, &pe) && pe.Code == "40P01"
}

func TestConcurrentBatchesOverOverlappingChildren(t *testing.T) {
	s := newStore(t)
	const width, groups = 16, 8
	// groups of parents sharing children across groups: child k depends on one parent from every group.
	var steps []job.StepSpec
	for g := 0; g < groups; g++ {
		for i := 0; i < width; i++ {
			steps = append(steps, st(fmt.Sprintf("p%d_%d", g, i)))
		}
	}
	for i := 0; i < width; i++ {
		var deps []string
		for g := 0; g < groups; g++ {
			deps = append(deps, fmt.Sprintf("p%d_%d", g, i))
		}
		steps = append(steps, st(fmt.Sprintf("child%d", i), deps...))
	}
	wf := submit(t, s, wfSpec(steps...))
	all := claimN(t, s, groups*width)
	byGroup := map[int][]job.Ref{}
	for _, j := range all {
		var g, i int
		_, _ = fmt.Sscanf(*j.Step, "p%d_%d", &g, &i)
		byGroup[g] = append(byGroup[g], j.Ref())
	}
	var wg sync.WaitGroup
	var deadlocks int
	var mu sync.Mutex
	for _, refs := range byGroup {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for attempt := 0; attempt < 20; attempt++ {
				_, err := s.CompleteBatch(context.Background(), refs)
				if err == nil {
					return
				}
				if !isDeadlock(err) {
					t.Errorf("CompleteBatch: %v", err)
					return
				}
				mu.Lock()
				deadlocks++
				mu.Unlock()
				time.Sleep(time.Duration(attempt+1) * 5 * time.Millisecond)
			}
			t.Error("batch never got through after repeated deadlock aborts")
		}()
	}
	wg.Wait()
	t.Logf("deadlock aborts retried: %d", deadlocks)
	if deadlocks != 0 {
		t.Errorf("%d deadlock aborts: dependents of one batch must be locked in a sorted pass so batches cannot deadlock", deadlocks)
	}
	want := map[string]job.Status{}
	for i := 0; i < width; i++ {
		want[fmt.Sprintf("child%d", i)] = job.StatusPending
	}
	expect(t, s, wf.ID, want)
	if got := claimN(t, s, 100); len(got) != width {
		t.Fatalf("claimed %d children, want %d, each exactly once", len(got), width)
	}
}

// A step that gives up cancels everything downstream of it at once; independent branches are untouched.
func TestFailureCancelsDescendantsOnly(t *testing.T) {
	s := newStore(t)
	wf := submit(t, s, wfSpec(st("a"), st("b", "a"), st("c", "b"), st("side"), st("side2", "side")))
	got := claimN(t, s, 10) // a and side
	var a, side job.Job
	for _, j := range got {
		if *j.Step == "a" {
			a = j
		} else {
			side = j
		}
	}
	if err := s.Fail(context.Background(), a.Ref(), queue.FailParams{Status: job.StatusDead, Err: "boom"}); err != nil {
		t.Fatal(err)
	}
	expect(t, s, wf.ID, map[string]job.Status{"a": job.StatusDead, "b": job.StatusCancelled, "c": job.StatusCancelled,
		"side": job.StatusRunning, "side2": job.StatusWaiting})
	cur, _ := s.GetWorkflow(context.Background(), "acme", wf.ID)
	if cur.Status != job.WorkflowRunning {
		t.Fatalf("status = %s while the side branch still runs, want running", cur.Status)
	}
	for _, step := range cur.Steps {
		if step.Name == "b" && (step.LastError == nil || !strings.Contains(*step.LastError, `upstream step "a" dead`)) {
			t.Errorf("b's last_error = %v, want it to name the failed upstream step", step.LastError)
		}
	}
	finish(t, s, side)
	finish(t, s, claimN(t, s, 1)[0]) // side2
	cur, _ = s.GetWorkflow(context.Background(), "acme", wf.ID)
	if cur.Status != job.WorkflowFailed {
		t.Fatalf("final status = %s, want failed", cur.Status)
	}
	expect(t, s, wf.ID, map[string]job.Status{"side2": job.StatusSucceeded})
}

// A permanently failed (not exhausted) step cancels downstream the same way.
func TestPermanentFailureCancelsDescendants(t *testing.T) {
	s := newStore(t)
	wf := submit(t, s, wfSpec(st("a"), st("b", "a")))
	a := claimN(t, s, 1)[0]
	if err := s.Fail(context.Background(), a.Ref(), queue.FailParams{Status: job.StatusFailed, Err: "bad payload"}); err != nil {
		t.Fatal(err)
	}
	expect(t, s, wf.ID, map[string]job.Status{"a": job.StatusFailed, "b": job.StatusCancelled})
}

// A retry is not a failure: a retrying step keeps its dependents waiting.
func TestRetryingStepKeepsDependentsWaiting(t *testing.T) {
	s := newStore(t)
	wf := submit(t, s, wfSpec(st("a"), st("b", "a")))
	a := claimN(t, s, 1)[0]
	if err := s.Fail(context.Background(), a.Ref(), queue.FailParams{Status: job.StatusRetrying, Delay: 0, Err: "try again"}); err != nil {
		t.Fatal(err)
	}
	expect(t, s, wf.ID, map[string]job.Status{"a": job.StatusRetrying, "b": job.StatusWaiting})
}

// The reaper path: a step whose lease expired with no attempts left dies, and its dependents are cancelled in
// the same statement.
func TestReaperDeathCancelsDescendants(t *testing.T) {
	s := newStore(t)
	spec := wfSpec(st("a"), st("b", "a"))
	spec.Steps[0].MaxAttempts = 1
	wf := submit(t, s, spec)
	if _, err := s.Claim(context.Background(), job.DefaultQueue, "w1", 1, 50*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	time.Sleep(150 * time.Millisecond)
	res, err := s.Reap(context.Background(), 10)
	if err != nil || res.Dead != 1 {
		t.Fatalf("reap: %+v %v", res, err)
	}
	expect(t, s, wf.ID, map[string]job.Status{"a": job.StatusDead, "b": job.StatusCancelled})
}

// Replaying the failed step brings its cancelled descendants back, and the workflow can then finish.
func TestReplayRevivesCancelledDescendants(t *testing.T) {
	s := newStore(t)
	wf := submit(t, s, wfSpec(st("a"), st("b", "a"), st("c", "b")))
	a := claimN(t, s, 1)[0]
	_ = s.Fail(context.Background(), a.Ref(), queue.FailParams{Status: job.StatusDead, Err: "boom"})
	expect(t, s, wf.ID, map[string]job.Status{"b": job.StatusCancelled, "c": job.StatusCancelled})

	if _, err := s.Replay(context.Background(), "acme", a.ID); err != nil {
		t.Fatal(err)
	}
	expect(t, s, wf.ID, map[string]job.Status{"a": job.StatusPending, "b": job.StatusWaiting, "c": job.StatusWaiting})
	finish(t, s, claimN(t, s, 1)[0])
	finish(t, s, claimN(t, s, 1)[0])
	finish(t, s, claimN(t, s, 1)[0])
	cur, _ := s.GetWorkflow(context.Background(), "acme", wf.ID)
	if cur.Status != job.WorkflowSucceeded {
		t.Fatalf("after replay the workflow is %s, want succeeded", cur.Status)
	}
}

// A descendant with TWO failed parents stays waiting after only one is replayed, and is released when the second
// has also been replayed and has succeeded.
func TestReplayWithTwoFailedParents(t *testing.T) {
	s := newStore(t)
	wf := submit(t, s, wfSpec(st("x"), st("y"), st("z", "x", "y")))
	for _, j := range claimN(t, s, 2) {
		_ = s.Fail(context.Background(), j.Ref(), queue.FailParams{Status: job.StatusDead, Err: "boom"})
	}
	expect(t, s, wf.ID, map[string]job.Status{"x": job.StatusDead, "y": job.StatusDead, "z": job.StatusCancelled})

	wfNow, _ := s.GetWorkflow(context.Background(), "acme", wf.ID)
	ids := map[string]string{}
	for _, step := range wfNow.Steps {
		ids[step.Name] = step.JobID
	}
	_, _ = s.Replay(context.Background(), "acme", ids["x"])
	expect(t, s, wf.ID, map[string]job.Status{"x": job.StatusPending, "y": job.StatusDead, "z": job.StatusWaiting})
	finish(t, s, claimN(t, s, 1)[0]) // x
	expect(t, s, wf.ID, map[string]job.Status{"z": job.StatusWaiting})
	if len(claimN(t, s, 5)) != 0 {
		t.Fatal("z became claimable while y is still dead")
	}
	_, _ = s.Replay(context.Background(), "acme", ids["y"])
	finish(t, s, claimN(t, s, 1)[0]) // y
	expect(t, s, wf.ID, map[string]job.Status{"z": job.StatusPending})
}

// A step the USER cancelled is not revived by a later replay of an unrelated failure.
func TestReplayDoesNotReviveUserCancelledSteps(t *testing.T) {
	s := newStore(t)
	wf := submit(t, s, wfSpec(st("a"), st("b", "a")))
	a := claimN(t, s, 1)[0]
	if _, err := s.CancelWorkflow(context.Background(), "acme", wf.ID); err != nil {
		t.Fatal(err)
	}
	_ = s.Fail(context.Background(), a.Ref(), queue.FailParams{Status: job.StatusDead, Err: "boom"})
	if _, err := s.Replay(context.Background(), "acme", a.ID); err != nil {
		t.Fatal(err)
	}
	expect(t, s, wf.ID, map[string]job.Status{"b": job.StatusCancelled})
}

// Cancel stops everything that has not started. A running step is allowed to finish and releases nothing.
func TestCancelWorkflow(t *testing.T) {
	s := newStore(t)
	wf := submit(t, s, wfSpec(st("a"), st("b", "a"), st("c"), st("d", "c")))
	got := claimN(t, s, 1) // one root running
	running := got[0]
	cancelled, err := s.CancelWorkflow(context.Background(), "acme", wf.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(claimN(t, s, 10)) != 0 {
		t.Fatal("a cancelled workflow still has claimable steps")
	}
	for _, step := range cancelled.Steps {
		if step.Name == *running.Step {
			if step.Status != job.StatusRunning {
				t.Errorf("the running step was interrupted: %s", step.Status)
			}
		} else if step.Status != job.StatusCancelled {
			t.Errorf("step %s is %s, want cancelled", step.Name, step.Status)
		}
	}
	finish(t, s, running)
	if len(claimN(t, s, 10)) != 0 {
		t.Fatal("finishing the running step released a cancelled dependent")
	}
	cur, _ := s.GetWorkflow(context.Background(), "acme", wf.ID)
	if cur.Status != job.WorkflowCancelled {
		t.Fatalf("status = %s, want cancelled", cur.Status)
	}
	if again, err := s.CancelWorkflow(context.Background(), "acme", wf.ID); err != nil || again.Status != job.WorkflowCancelled {
		t.Fatalf("second cancel: %v %v", again.Status, err)
	}
}

// Cancel racing with a parent finishing: whichever commits first, no step is both cancelled and run, and the
// counters stay consistent.
func TestCancelRacingWithRelease(t *testing.T) {
	for i := 0; i < 15; i++ {
		s := newStore(t)
		wf := submit(t, s, wfSpec(st("a"), st("b", "a")))
		a := claimN(t, s, 1)[0]
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); _ = s.Complete(context.Background(), a.Ref()) }()
		go func() { defer wg.Done(); _, _ = s.CancelWorkflow(context.Background(), "acme", wf.ID) }()
		wg.Wait()
		got := statusOf(t, s, wf.ID)
		if got["b"] != job.StatusPending && got["b"] != job.StatusCancelled {
			t.Fatalf("iteration %d: b is %q", i, got["b"])
		}
		if got["b"] == job.StatusCancelled && len(claimN(t, s, 5)) != 0 {
			t.Fatalf("iteration %d: b is cancelled but was still claimable", i)
		}
		assertInvariants(t, s, wf.ID)
	}
}

func TestWorkflowSubmitIsIdempotent(t *testing.T) {
	s := newStore(t)
	key := "nightly-2026-11-20"
	spec := wfSpec(st("a"), st("b", "a"))
	spec.IdempotencyKey = &key
	first, created, err := s.EnqueueWorkflow(context.Background(), spec)
	if err != nil || !created {
		t.Fatalf("first: %v %v", created, err)
	}
	again, created, err := s.EnqueueWorkflow(context.Background(), spec)
	if err != nil || created {
		t.Fatalf("retry: created=%v err=%v", created, err)
	}
	if again.ID != first.ID || len(again.Steps) != 2 {
		t.Fatalf("retry returned a different workflow: %s vs %s", again.ID, first.ID)
	}
	var n int
	_ = s.Pool().QueryRow(context.Background(), `SELECT count(*) FROM jobs WHERE workflow_id IS NOT NULL`).Scan(&n)
	if n != 2 {
		t.Fatalf("%d step rows exist after a retried submit, want 2", n)
	}
	// the same key from another tenant is a different workflow
	other := spec
	other.TenantID = "globex"
	if wf, created, err := s.EnqueueWorkflow(context.Background(), other); err != nil || !created || wf.ID == first.ID {
		t.Fatalf("other tenant: %v %v", created, err)
	}
	// FindWorkflowBySpec is the lookup the API uses when the queue is full
	if found, err := s.FindWorkflowBySpec(context.Background(), spec); err != nil || found.ID != first.ID {
		t.Fatalf("FindWorkflowBySpec: %v %v", found.ID, err)
	}
}

// The per-step key encoding cannot collide: key "a" with step "b:c" must not match key "a:b" with step "c".
func TestWorkflowStepKeysDoNotCollide(t *testing.T) {
	s := newStore(t)
	k1, k2 := "a", "a:b"
	one := wfSpec(st("b:c"))
	one.IdempotencyKey = &k1
	two := wfSpec(st("c"))
	two.IdempotencyKey = &k2
	w1 := submit(t, s, one)
	w2 := submit(t, s, two)
	if w1.ID == w2.ID {
		t.Fatal("two different workflows were treated as one submission")
	}
}

// Submission is all or nothing: a failure on a later step leaves no earlier step behind.
func TestWorkflowSubmitIsAtomic(t *testing.T) {
	s := newStore(t)
	spec := wfSpec(st("a"), st("b", "a"), st("c", "b"))
	spec.Steps[2].Payload = []byte(`{not json`) // rejected by Postgres when the third insert runs
	if _, _, err := s.EnqueueWorkflow(context.Background(), spec); err == nil {
		t.Fatal("a step with an invalid payload was accepted")
	}
	var n int
	_ = s.Pool().QueryRow(context.Background(), `SELECT count(*) FROM jobs`).Scan(&n)
	if n != 0 {
		t.Fatalf("%d rows were left behind by a failed submit", n)
	}
}

func TestEnqueueWorkflowValidates(t *testing.T) {
	s := newStore(t)
	_, _, err := s.EnqueueWorkflow(context.Background(), wfSpec(st("a", "b"), st("b", "a")))
	if !errors.Is(err, job.ErrInvalidWorkflow) {
		t.Fatalf("a cycle must be rejected as an invalid workflow, got %v", err)
	}
}

func TestWorkflowTenantIsolation(t *testing.T) {
	s := newStore(t)
	wf := submit(t, s, wfSpec(st("a")))
	if _, err := s.GetWorkflow(context.Background(), "globex", wf.ID); !errors.Is(err, queue.ErrNotFound) {
		t.Fatalf("another tenant read the workflow: %v", err)
	}
	if _, err := s.CancelWorkflow(context.Background(), "globex", wf.ID); !errors.Is(err, queue.ErrNotFound) {
		t.Fatalf("another tenant cancelled the workflow: %v", err)
	}
	if _, err := s.GetWorkflow(context.Background(), "acme", "not-a-uuid"); !errors.Is(err, queue.ErrNotFound) {
		t.Fatalf("invalid id: %v", err)
	}
}

// Jobs outside a workflow never run the trigger function and behave exactly as before.
func TestPlainJobsAreUnaffected(t *testing.T) {
	s := newStore(t)
	j := mustEnqueue(t, s, nj("plain"))
	got := claimN(t, s, 1)
	if len(got) != 1 || got[0].WorkflowID != nil || got[0].Step != nil {
		t.Fatalf("plain job: %+v", got)
	}
	finish(t, s, got[0])
	final, _ := s.Get(context.Background(), "acme", j.ID)
	if final.Status != job.StatusSucceeded {
		t.Fatalf("status %s", final.Status)
	}
}

// Retention removes cancelled steps and their dependency rows.
func TestRetentionDeletesCancelledStepsAndEdges(t *testing.T) {
	s := newStore(t)
	wf := submit(t, s, wfSpec(st("a"), st("b", "a")))
	a := claimN(t, s, 1)[0]
	_ = s.Fail(context.Background(), a.Ref(), queue.FailParams{Status: job.StatusDead, Err: "boom"})
	if _, err := s.Pool().Exec(context.Background(), `UPDATE jobs SET finished_at = now() - interval '2 days' WHERE workflow_id = $1`, wf.ID); err != nil {
		t.Fatal(err)
	}
	n, err := s.DeleteFinished(context.Background(), 24*time.Hour, 100)
	if err != nil || n != 2 {
		t.Fatalf("deleted %d (%v), want both steps", n, err)
	}
	var edges int
	_ = s.Pool().QueryRow(context.Background(), `SELECT count(*) FROM job_deps`).Scan(&edges)
	if edges != 0 {
		t.Fatalf("%d dependency rows left behind", edges)
	}
}

// Waiting steps are visible in the depth metric, and are not counted as ready.
func TestDepthCountsWaitingSteps(t *testing.T) {
	s := newStore(t)
	submit(t, s, wfSpec(st("a"), st("b", "a"), st("c", "a")))
	rows, err := s.Depth(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	counts := map[job.Status]int64{}
	for _, r := range rows {
		counts[r.Status] += r.Count
	}
	if counts[job.StatusWaiting] != 2 || counts[job.StatusPending] != 1 {
		t.Fatalf("depth = %v, want 2 waiting and 1 pending", counts)
	}
	ages, err := s.OldestReady(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if ages["default"] > 5*time.Second {
		t.Fatalf("oldest ready = %v: waiting steps must not count as ready", ages["default"])
	}
}

// After a step succeeds, NotifyReleased wakes listeners for the queue of the released step (and only then).
func TestNotifyReleasedWakesListenersForTheChildsQueue(t *testing.T) {
	pool := testdb.New(t, 10)
	s := queue.New(pool)
	n := queue.NewNotifier(pool, 0, nil)
	defer n.Close()
	s.SetNotifier(n)
	l := startListener(t, pool, "emails")

	spec := wfSpec(st("a"), st("b", "a"))
	spec.Steps[1].Queue = "emails"
	wf := submit(t, s, spec)
	if woke(l, 300*time.Millisecond) { // root is in "default": not this listener's queue
		t.Fatal("woke for a queue it does not serve")
	}
	a := claimN(t, s, 1)[0]
	finish(t, s, a)
	s.NotifyReleased(context.Background(), a.ID)
	if !woke(l, 3*time.Second) {
		t.Fatal("releasing a step into the emails queue did not wake its listener")
	}
	_ = wf
}

// The fencing token carries a hint, taken from the claim, that tells CompleteBatch whether any job in the batch
// is a workflow step; only then does it pay for the dependent-lock pass (see CompleteBatch).
func TestRefCarriesWhetherTheJobIsAWorkflowStep(t *testing.T) {
	s := newStore(t)
	mustEnqueue(t, s, nj("plain"))
	submit(t, s, wfSpec(st("a")))
	got := claimN(t, s, 10)
	if len(got) != 2 {
		t.Fatalf("claimed %d", len(got))
	}
	for _, j := range got {
		if want := j.WorkflowID != nil; j.Ref().InWorkflow != want {
			t.Errorf("job %v: Ref().InWorkflow = %v, want %v", j.Step, j.Ref().InWorkflow, want)
		}
	}
}

// A batch mixing plain jobs and workflow steps completes all of them and still releases the dependents.
func TestCompleteBatchMixesPlainJobsAndWorkflowSteps(t *testing.T) {
	s := newStore(t)
	for i := 0; i < 5; i++ {
		mustEnqueue(t, s, nj("plain"))
	}
	wf := submit(t, s, wfSpec(st("a"), st("b", "a")))
	js := claimN(t, s, 20) // five plain jobs and step a
	refs := make([]job.Ref, len(js))
	for i, j := range js {
		refs[i] = j.Ref()
	}
	ok, err := s.CompleteBatch(context.Background(), refs)
	if err != nil {
		t.Fatal(err)
	}
	for i, o := range ok {
		if !o {
			t.Fatalf("ref %d rejected", i)
		}
	}
	expect(t, s, wf.ID, map[string]job.Status{"a": job.StatusSucceeded, "b": job.StatusPending})
	var succeeded int
	_ = s.Pool().QueryRow(context.Background(), `SELECT count(*) FROM jobs WHERE status = 'succeeded' AND workflow_id IS NULL`).Scan(&succeeded)
	if succeeded != 5 {
		t.Fatalf("%d plain jobs succeeded, want 5", succeeded)
	}
}
