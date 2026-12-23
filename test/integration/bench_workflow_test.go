package integration

import (
	"context"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/vasistamagam/distributed-jobscheduler/internal/job"
	"github.com/vasistamagam/distributed-jobscheduler/internal/queue"
	"github.com/vasistamagam/distributed-jobscheduler/internal/worker"
)

// randomSpec builds a random DAG: every step may depend on any earlier step with probability p.
func randomSpec(rng *rand.Rand, steps int, p float64) job.WorkflowSpec {
	spec := job.WorkflowSpec{TenantID: "acme"}
	for i := 0; i < steps; i++ {
		s := step(fmt.Sprintf("s%d", i), "noop")
		for j := 0; j < i; j++ {
			if rng.Float64() < p {
				s.DependsOn = append(s.DependsOn, fmt.Sprintf("s%d", j))
			}
		}
		spec.Steps = append(spec.Steps, s)
	}
	return spec
}

// BenchmarkDrainWorkflows runs 400 random 20-step workflows (8,000 steps) on 8 workers and reports steps/s: the
// throughput of dependency-gated work, to compare with BenchmarkDrainPlainJobs.
func BenchmarkDrainWorkflows(b *testing.B) {
	const workflows, steps, workers = 400, 20, 8
	for _, batch := range []bool{false, true} {
		b.Run(fmt.Sprintf("batch=%v", batch), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				e := newEnv(b, 60)
				rng := rand.New(rand.NewPCG(3, 5))
				reg := worker.NewRegistry()
				_ = reg.Register("noop", func(context.Context, job.Job) error { return nil })
				var ids []string
				for w := 0; w < workflows; w++ {
					wf, _, err := e.store.EnqueueWorkflow(context.Background(), randomSpec(rng, steps, 0.15))
					if err != nil {
						b.Fatal(err)
					}
					ids = append(ids, wf.ID)
				}
				b.StartTimer()
				start := time.Now()
				var fleet []*running
				for w := 0; w < workers; w++ {
					cfg := fastCfg(fmt.Sprintf("b%02d", w))
					cfg.Concurrency = 8
					cfg.BatchSize = 25
					cfg.Lease = 5 * time.Minute
					cfg.HeartbeatInterval = time.Minute
					cfg.PollInterval = 20 * time.Millisecond
					cfg.CompleteBatch = batch
					fleet = append(fleet, startWorker(b, e.store, reg, cfg))
				}
				eventually(b, 5*time.Minute, "every workflow to finish", func() bool {
					ok, other := countStatus(b, e)
					return ok == workflows*steps && other == 0
				})
				elapsed := time.Since(start)
				b.StopTimer()
				for _, w := range fleet {
					_ = w.stop(b)
				}
				b.ReportMetric(float64(workflows*steps)/elapsed.Seconds(), "steps/s")
				_ = ids
			}
		})
	}
}

// BenchmarkChainHop measures how long one step-to-step hop takes in a 30-step chain on 4 idle workers whose poll is
// 1 s (the default): the latency a workflow pays between a step finishing and the next one starting.
func BenchmarkChainHop(b *testing.B) {
	const hops = 30
	for _, mode := range []string{"poll", "notify"} {
		b.Run(mode, func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				e := newEnv(b, 30)
				reg := worker.NewRegistry()
				_ = reg.Register("noop", func(context.Context, job.Job) error { return nil })
				spec := job.WorkflowSpec{TenantID: "acme"}
				for h := 0; h < hops; h++ {
					s := step(fmt.Sprintf("s%d", h), "noop")
					if h > 0 {
						s.DependsOn = []string{fmt.Sprintf("s%d", h-1)}
					}
					spec.Steps = append(spec.Steps, s)
				}
				var stop func()
				if mode == "notify" {
					dsn := e.pool.Config().ConnString()
					n := queue.NewNotifier(e.pool, 5*time.Millisecond, nil)
					e.store.SetNotifier(n)
					f := startNotifyFleet(b, e, 4, time.Second, time.Second, dsn, reg)
					for _, l := range f.listeners {
						eventually(b, 10*time.Second, "listener", l.Healthy)
					}
					stop = func() {
						for _, w := range f.fleet {
							_ = w.stop(b)
						}
						n.Close()
					}
				} else {
					fleet := startFleet2(b, e, 4, reg)
					stop = func() {
						for _, w := range fleet {
							_ = w.stop(b)
						}
					}
				}
				time.Sleep(300 * time.Millisecond) // every worker idle
				b.StartTimer()
				start := time.Now()
				wf, _, err := e.store.EnqueueWorkflow(context.Background(), spec)
				if err != nil {
					b.Fatal(err)
				}
				eventually(b, time.Minute, "the chain to finish", func() bool {
					got, err := e.store.GetWorkflow(context.Background(), "acme", wf.ID)
					return err == nil && got.Status == job.WorkflowSucceeded
				})
				elapsed := time.Since(start)
				b.StopTimer()
				stop()
				// "ms/hop" divides the whole run, which includes the FIRST step waiting to be picked up (up to a poll
				// interval when nothing announces it). "ms/hop-steady" is the database's own view of the hops after
				// that: the time from the first step's commit to the last one's, over the hops between them.
				var steady float64
				if err := e.pool.QueryRow(context.Background(), `
					SELECT EXTRACT(EPOCH FROM (max(finished_at) - min(finished_at))) * 1000 / (count(*) - 1)
					FROM jobs WHERE workflow_id = $1`, wf.ID).Scan(&steady); err != nil {
					b.Fatal(err)
				}
				b.ReportMetric(float64(elapsed.Milliseconds())/hops, "ms/hop")
				b.ReportMetric(steady, "ms/hop-steady")
			}
		})
	}
}

func startFleet2(b testing.TB, e *env, n int, reg *worker.Registry) []*running {
	var fleet []*running
	for i := 0; i < n; i++ {
		cfg := fastCfg(fmt.Sprintf("h%02d", i))
		cfg.PollInterval = time.Second // the shipped default
		fleet = append(fleet, startWorker(b, e.store, reg, cfg))
	}
	return fleet
}
