package integration

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vasistamagam/distributed-jobscheduler/internal/job"
	"github.com/vasistamagam/distributed-jobscheduler/internal/queue"
	"github.com/vasistamagam/distributed-jobscheduler/internal/worker"
)

// stepLog records, for every step execution, when it started and finished, so a test can check the one property
// a workflow exists to provide: a step never starts before ALL of its parents have finished.
type stepLog struct {
	mu       sync.Mutex
	starts   map[string]time.Time // key: workflow/step
	finishes map[string]time.Time
	runs     map[string]int
	parents  map[string][]string // key -> parent keys
	violated []string
}

func newStepLog() *stepLog {
	return &stepLog{starts: map[string]time.Time{}, finishes: map[string]time.Time{}, runs: map[string]int{}, parents: map[string][]string{}}
}

func (l *stepLog) register(wf string, spec job.WorkflowSpec) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, st := range spec.Steps {
		for _, d := range st.DependsOn {
			l.parents[wf+"/"+st.Name] = append(l.parents[wf+"/"+st.Name], wf+"/"+d)
		}
	}
}

func (l *stepLog) begin(key string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	l.runs[key]++
	if _, ok := l.starts[key]; !ok {
		l.starts[key] = now
	}
	for _, p := range l.parents[key] {
		f, done := l.finishes[p]
		if !done || f.After(now) {
			l.violated = append(l.violated, fmt.Sprintf("%s started before its parent %s finished", key, p))
		}
	}
}

func (l *stepLog) end(key string) {
	l.mu.Lock()
	l.finishes[key] = time.Now()
	l.mu.Unlock()
}

func (l *stepLog) handler(delay time.Duration) worker.Handler {
	return func(ctx context.Context, j job.Job) error {
		key := *j.WorkflowID + "/" + *j.Step
		l.begin(key)
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return ctx.Err()
		}
		l.end(key)
		return nil
	}
}

func startFleet(t *testing.T, e *env, n int, reg *worker.Registry, mod func(*worker.Config)) []*running {
	t.Helper()
	var fleet []*running
	for i := 0; i < n; i++ {
		cfg := fastCfg(fmt.Sprintf("wf%02d", i))
		cfg.Concurrency = 6
		cfg.PollInterval = 20 * time.Millisecond
		if mod != nil {
			mod(&cfg)
		}
		fleet = append(fleet, startWorker(t, e.store, reg, cfg))
	}
	return fleet
}

func stopFleet(t *testing.T, fleet []*running) {
	t.Helper()
	for _, w := range fleet {
		if err := w.stop(t); err != nil {
			t.Errorf("worker stop: %v", err)
		}
	}
}

func waitWorkflow(t *testing.T, e *env, id string, want job.WorkflowStatus, within time.Duration) queue.Workflow {
	t.Helper()
	var wf queue.Workflow
	eventually(t, within, "workflow "+id+" to become "+string(want), func() bool {
		var err error
		wf, err = e.store.GetWorkflow(context.Background(), "acme", id)
		return err == nil && wf.Status == want
	})
	return wf
}

func step(name, typ string, deps ...string) job.StepSpec {
	return job.StepSpec{Name: name, Type: typ, DependsOn: deps, MaxAttempts: 3}
}

// A diamond through real workers: the join runs after both branches, every step exactly once.
func TestWorkflowDiamondRunsInOrder(t *testing.T) {
	e := newEnv(t, 30)
	log := newStepLog()
	reg := worker.NewRegistry()
	_ = reg.Register("work", log.handler(30*time.Millisecond))
	spec := job.WorkflowSpec{TenantID: "acme", Steps: []job.StepSpec{
		step("extract", "work"), step("clean", "work", "extract"), step("enrich", "work", "extract"), step("load", "work", "clean", "enrich")}}
	wf, _, err := e.store.EnqueueWorkflow(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	log.register(wf.ID, spec)
	fleet := startFleet(t, e, 3, reg, nil)
	waitWorkflow(t, e, wf.ID, job.WorkflowSucceeded, 20*time.Second)
	stopFleet(t, fleet)
	if len(log.violated) != 0 {
		t.Fatalf("ordering violated: %v", log.violated)
	}
	for _, name := range []string{"extract", "clean", "enrich", "load"} {
		if n := log.runs[wf.ID+"/"+name]; n != 1 {
			t.Errorf("step %s ran %d times, want exactly 1", name, n)
		}
	}
}

// Many random DAGs at once on a fleet of workers: for every step of every workflow, it runs exactly once and never
// before all of its parents finished. Random shapes (chains, fans, diamonds, wide joins) exercise the counter and
// the sorted locking far harder than hand-written cases.
func TestRandomWorkflowsRespectDependencies(t *testing.T) {
	workflows, maxSteps := 60, 14
	if testing.Short() {
		workflows = 15
	}
	e := newEnv(t, 60)
	log := newStepLog()
	reg := worker.NewRegistry()
	_ = reg.Register("work", log.handler(2*time.Millisecond))
	rng := rand.New(rand.NewPCG(7, 11))

	type sub struct {
		id    string
		steps int
	}
	var subs []sub
	totalSteps := 0
	for w := 0; w < workflows; w++ {
		n := 2 + rng.IntN(maxSteps-1)
		spec := job.WorkflowSpec{TenantID: "acme"}
		for i := 0; i < n; i++ {
			s := step(fmt.Sprintf("s%d", i), "work")
			// each step may depend on any earlier step: always acyclic, with chains, fans and wide joins
			for j := 0; j < i; j++ {
				if rng.Float64() < 0.3 {
					s.DependsOn = append(s.DependsOn, fmt.Sprintf("s%d", j))
				}
			}
			spec.Steps = append(spec.Steps, s)
		}
		wf, _, err := e.store.EnqueueWorkflow(context.Background(), spec)
		if err != nil {
			t.Fatal(err)
		}
		log.register(wf.ID, spec)
		subs = append(subs, sub{wf.ID, n})
		totalSteps += n
	}
	fleet := startFleet(t, e, 8, reg, func(c *worker.Config) { c.CompleteBatch = true })
	for _, s := range subs {
		waitWorkflow(t, e, s.id, job.WorkflowSucceeded, 90*time.Second)
	}
	stopFleet(t, fleet)

	if len(log.violated) != 0 {
		t.Fatalf("%d ordering violations, first: %v", len(log.violated), log.violated[0])
	}
	log.mu.Lock()
	defer log.mu.Unlock()
	ran := 0
	for key, n := range log.runs {
		ran++
		if n != 1 {
			t.Errorf("step %s ran %d times, want exactly 1", key, n)
		}
	}
	if ran != totalSteps {
		t.Fatalf("%d distinct steps ran, want %d: a step was lost", ran, totalSteps)
	}
	t.Logf("%d workflows, %d steps, all ran exactly once in dependency order", workflows, totalSteps)
}

// A step that fails once and then succeeds keeps its dependents waiting through the retry, and they run after it.
func TestRetriedStepStillGatesItsDependents(t *testing.T) {
	e := newEnv(t, 20)
	log := newStepLog()
	reg := worker.NewRegistry()
	var attempts atomic.Int32
	_ = reg.Register("flaky", func(ctx context.Context, j job.Job) error {
		key := *j.WorkflowID + "/" + *j.Step
		log.begin(key)
		if attempts.Add(1) == 1 {
			return fmt.Errorf("first attempt fails")
		}
		log.end(key)
		return nil
	})
	_ = reg.Register("work", log.handler(5*time.Millisecond))
	spec := job.WorkflowSpec{TenantID: "acme", Steps: []job.StepSpec{step("a", "flaky"), step("b", "work", "a")}}
	wf, _, _ := e.store.EnqueueWorkflow(context.Background(), spec)
	log.register(wf.ID, spec)
	fleet := startFleet(t, e, 2, reg, nil)
	waitWorkflow(t, e, wf.ID, job.WorkflowSucceeded, 20*time.Second)
	stopFleet(t, fleet)
	if len(log.violated) != 0 {
		t.Fatalf("ordering violated: %v", log.violated)
	}
	if attempts.Load() != 2 {
		t.Fatalf("flaky step ran %d times, want 2 (fail, then succeed)", attempts.Load())
	}
}

// A permanently failing step cancels everything downstream; an independent branch still completes, and the
// workflow ends up failed.
func TestFailedStepCancelsDownstreamButNotTheSideBranch(t *testing.T) {
	e := newEnv(t, 20)
	reg := worker.NewRegistry()
	_ = reg.Register("ok", func(context.Context, job.Job) error { return nil })
	_ = reg.Register("bad", func(context.Context, job.Job) error { return worker.Permanent(fmt.Errorf("bad input")) })
	spec := job.WorkflowSpec{TenantID: "acme", Steps: []job.StepSpec{
		step("a", "bad"), step("b", "ok", "a"), step("c", "ok", "b"), step("side", "ok"), step("side2", "ok", "side")}}
	wf, _, _ := e.store.EnqueueWorkflow(context.Background(), spec)
	fleet := startFleet(t, e, 2, reg, nil)
	got := waitWorkflow(t, e, wf.ID, job.WorkflowFailed, 20*time.Second)
	stopFleet(t, fleet)
	want := map[string]job.Status{"a": job.StatusFailed, "b": job.StatusCancelled, "c": job.StatusCancelled, "side": job.StatusSucceeded, "side2": job.StatusSucceeded}
	for _, s := range got.Steps {
		if want[s.Name] != s.Status {
			t.Errorf("step %s is %s, want %s", s.Name, s.Status, want[s.Name])
		}
	}
}

// A step that is interrupted (its worker is told to stop and the grace period runs out) is released and re-run by
// another worker without losing the workflow: its dependents wait for the successful run.
func TestStepSurvivesItsWorkerBeingStopped(t *testing.T) {
	e := newEnv(t, 20)
	log := newStepLog()
	reg := worker.NewRegistry()
	var started atomic.Int32
	_ = reg.Register("slow", func(ctx context.Context, j job.Job) error {
		key := *j.WorkflowID + "/" + *j.Step
		log.begin(key)
		if started.Add(1) == 1 {
			<-ctx.Done() // the first worker is stopped while this runs
			return ctx.Err()
		}
		log.end(key)
		return nil
	})
	_ = reg.Register("work", log.handler(5*time.Millisecond))
	spec := job.WorkflowSpec{TenantID: "acme", Steps: []job.StepSpec{step("a", "slow"), step("b", "work", "a")}}
	wf, _, _ := e.store.EnqueueWorkflow(context.Background(), spec)
	log.register(wf.ID, spec)

	cfg := fastCfg("victim")
	cfg.PollInterval = 20 * time.Millisecond
	cfg.ShutdownGrace = 200 * time.Millisecond
	victim := startWorker(t, e.store, reg, cfg)
	eventually(t, 10*time.Second, "the step to start on the first worker", func() bool { return started.Load() == 1 })
	_ = victim.stop(t) // forced release after the grace period
	fleet := startFleet(t, e, 2, reg, nil)
	waitWorkflow(t, e, wf.ID, job.WorkflowSucceeded, 30*time.Second)
	stopFleet(t, fleet)
	if len(log.violated) != 0 {
		t.Fatalf("ordering violated: %v", log.violated)
	}
}

// With wake-up notifications on, a chain of steps advances in milliseconds per hop even though every worker's poll
// is 30 s: the finished step nudges its own worker and hints the others.
func TestChainAdvancesByNotificationNotByPolling(t *testing.T) {
	e := newEnv(t, 30)
	dsn := e.pool.Config().ConnString()
	n := queue.NewNotifier(e.pool, 5*time.Millisecond, nil)
	defer n.Close()
	e.store.SetNotifier(n)
	log := newStepLog()
	reg := worker.NewRegistry()
	_ = reg.Register("work", log.handler(time.Millisecond))

	const hops = 12
	spec := job.WorkflowSpec{TenantID: "acme"}
	for i := 0; i < hops; i++ {
		s := step(fmt.Sprintf("s%d", i), "work")
		if i > 0 {
			s.DependsOn = []string{fmt.Sprintf("s%d", i-1)}
		}
		spec.Steps = append(spec.Steps, s)
	}
	f := startNotifyFleet(t, e, 4, 30*time.Second, 30*time.Second, dsn, reg)
	f.waitListening(t)
	time.Sleep(300 * time.Millisecond)
	begin := time.Now()
	wf, _, err := e.store.EnqueueWorkflow(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	log.register(wf.ID, spec)
	waitWorkflow(t, e, wf.ID, job.WorkflowSucceeded, 20*time.Second)
	took := time.Since(begin)
	f.stop(t)
	t.Logf("%d-step chain finished in %v (%.0f ms per hop) with a 30 s poll", hops, took.Round(time.Millisecond), float64(took.Milliseconds())/hops)
	if took > 5*time.Second {
		t.Fatalf("the chain took %v: steps waited for the 30 s poll instead of being woken", took)
	}
}
