package integration

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/vasistamagam/distributed-jobscheduler/internal/job"
)

// BenchmarkCompleteStatements times the completion statements themselves for plain jobs, with no workers, no
// scheduling and no contention, so it is far less noisy than a whole-fleet drain: claim 10,000 jobs, then record
// them as succeeded one at a time (Complete) and 25 at a time (CompleteBatch), and report microseconds per job.
//
// It exists to answer "did this schema or SQL change slow the completion path of plain jobs?": run it on the old and
// new code alternating against the same Postgres. DISABLE_WF_TRIGGER=1 disables the workflow trigger (when it
// exists) so its cost can be told apart from the rest; DISABLE_OUTBOX_TRIGGER=1 does the same for the outbox trigger,
// whose WHEN clause (emit_events) is evaluated on every terminal status change even for jobs that did not opt in.
func BenchmarkCompleteStatements(b *testing.B) {
	const total = 10_000
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		e := newEnv(b, 20)
		ctx := context.Background()
		if os.Getenv("DISABLE_WF_TRIGGER") == "1" {
			_, _ = e.pool.Exec(ctx, `ALTER TABLE jobs DISABLE TRIGGER jobs_workflow_transition`)
		}
		if os.Getenv("DISABLE_OUTBOX_TRIGGER") == "1" {
			_, _ = e.pool.Exec(ctx, `ALTER TABLE jobs DISABLE TRIGGER jobs_emit_event`)
		}
		bulkInsert(b, e, "count", 2*total)
		var refs []job.Ref
		for len(refs) < 2*total {
			js, err := e.store.Claim(ctx, job.DefaultQueue, "bench", 200, time.Hour)
			if err != nil || len(js) == 0 {
				b.Fatalf("claim: %v (%d claimed)", err, len(refs))
			}
			for _, j := range js {
				refs = append(refs, j.Ref())
			}
		}
		single, batched := refs[:total], refs[total:]

		b.StartTimer()
		t0 := time.Now()
		for _, r := range single {
			if err := e.store.Complete(ctx, r); err != nil {
				b.Fatal(err)
			}
		}
		singleDur := time.Since(t0)
		t1 := time.Now()
		for off := 0; off < len(batched); off += 25 {
			if _, err := e.store.CompleteBatch(ctx, batched[off:off+25]); err != nil {
				b.Fatal(err)
			}
		}
		batchDur := time.Since(t1)
		b.StopTimer()
		b.ReportMetric(float64(singleDur.Microseconds())/total, "us/Complete")
		b.ReportMetric(float64(batchDur.Microseconds())/total, "us/job(batch25)")
	}
}
