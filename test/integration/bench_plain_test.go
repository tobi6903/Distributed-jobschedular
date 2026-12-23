package integration

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/vasistamagam/distributed-jobscheduler/internal/job"
	"github.com/vasistamagam/distributed-jobscheduler/internal/worker"
)

// BenchmarkDrainPlainJobs drains a backlog of no-op jobs (none of them in a workflow) with 8 workers, with and
// without completion batching, and reports jobs/s. It exists to catch a regression on the plain-job hot path: run
// it before and after a schema or SQL change, alternating, against the same Postgres (noise on a shared machine is
// large, so compare medians of several alternating runs):
//
//	TEST_DATABASE_URL=... REQUIRE_TEST_DB=1 go test -run '^$' -bench DrainPlainJobs -benchtime 1x ./test/integration/
func BenchmarkDrainPlainJobs(b *testing.B) {
	const total, workers = 20_000, 8
	for _, batch := range []bool{false, true} {
		b.Run(fmt.Sprintf("batch=%v", batch), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				e := newEnv(b, 60)
				bulkInsert(b, e, "count", total)
				reg := worker.NewRegistry()
				_ = reg.Register("count", func(context.Context, job.Job) error { return nil })
				b.StartTimer()
				start := time.Now()
				var fleet []*running
				for w := 0; w < workers; w++ {
					cfg := fastCfg(fmt.Sprintf("b%02d", w))
					cfg.Concurrency = 8
					cfg.BatchSize = 25
					cfg.Lease = 5 * time.Minute
					cfg.HeartbeatInterval = time.Minute
					cfg.CompleteBatch = batch
					fleet = append(fleet, startWorker(b, e.store, reg, cfg))
				}
				eventually(b, 5*time.Minute, "the backlog to drain", func() bool {
					ok, other := countStatus(b, e)
					return ok == total && other == 0
				})
				elapsed := time.Since(start)
				b.StopTimer()
				for _, w := range fleet {
					_ = w.stop(b)
				}
				b.ReportMetric(float64(total)/elapsed.Seconds(), "jobs/s")
			}
		})
	}
}
