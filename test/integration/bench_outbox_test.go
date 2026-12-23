package integration

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/vasistamagam/distributed-jobscheduler/internal/job"
	"github.com/vasistamagam/distributed-jobscheduler/internal/outbox"
)

// BenchmarkRelayThroughput measures how fast the outbox relay delivers events to a receiver that answers at once:
// 5,000 pending events are written straight into the outbox table, one relay runs, and the benchmark reports
// delivered events per second for several delivery-concurrency settings. The receiver is a local httptest server,
// so this is the relay's own ceiling (claim, HTTP, signature, ack) and not a real receiver's speed. Every delivery
// records its result with its own commit, so with a small connection pool the pool, not the concurrency setting, is
// the limit: the pool=5 case is the size the scheduler binary runs with. Each setting runs twice, back to back:
// acks=single (one UPDATE and commit per delivered event, the first version) and acks=batched (group commit, the
// default), so every pair shares the same machine conditions.
func BenchmarkRelayThroughput(b *testing.B) {
	const total = 5000
	type setting struct {
		conc, pool int
		single     bool
	}
	var matrix []setting
	for _, c := range [][2]int{{1, 100}, {4, 100}, {16, 100}, {64, 100}, {16, 5}, {32, 5}, {64, 5}} {
		matrix = append(matrix, setting{c[0], c[1], true}, setting{c[0], c[1], false})
	}
	for _, c := range matrix {
		conc := c.conc
		acks := "batched"
		if c.single {
			acks = "single"
		}
		b.Run(fmt.Sprintf("concurrency=%d/pool=%d/acks=%s", conc, c.pool, acks), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				e := newEnv(b, int32(c.pool))
				ctx, cancel := context.WithCancel(context.Background())
				srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
				ep, err := outbox.NewStore(e.pool, true).Create(ctx, "acme", srv.URL, nil)
				if err != nil {
					b.Fatal(err)
				}
				if _, err := e.pool.Exec(ctx, `
					INSERT INTO outbox (endpoint_id, tenant_id, event_type, job_id, payload)
					SELECT $1, 'acme', 'job.succeeded', gen_random_uuid(), '{"type":"job.succeeded"}'::jsonb
					FROM generate_series(1, $2)`, ep.ID, total); err != nil {
					b.Fatal(err)
				}
				cfg := outbox.DefaultConfig()
				cfg.AllowPrivate = true
				cfg.Concurrency = conc
				cfg.SingleAcks = c.single
				// cfg.Poll stays at its default (1 s): a short poll hid a bug in Run's slot handling in the first version of this
				// benchmark, because the loop slept at the poll interval whenever the slots were busy.
				cfg.Backoff = job.Backoff{Base: time.Second, Cap: time.Second}
				relay := outbox.NewRelay(e.pool, cfg, quietLogger(), nil)

				b.StartTimer()
				start := time.Now()
				done := make(chan struct{})
				go func() { defer close(done); relay.Run(ctx) }()
				for {
					var left int
					_ = e.pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox WHERE status <> 'delivered'`).Scan(&left)
					if left == 0 {
						break
					}
					time.Sleep(5 * time.Millisecond)
				}
				elapsed := time.Since(start)
				b.StopTimer()
				cancel()
				<-done
				srv.Close()
				b.ReportMetric(float64(total)/elapsed.Seconds(), "events/s")
			}
		})
	}
}
