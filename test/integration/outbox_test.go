package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vasistamagam/distributed-jobscheduler/internal/job"
	"github.com/vasistamagam/distributed-jobscheduler/internal/outbox"
	"github.com/vasistamagam/distributed-jobscheduler/internal/worker"
)

// receiver is a webhook endpoint that misbehaves on purpose and keeps an exact record of what it accepted.
type receiver struct {
	secret string
	down   atomic.Bool // true: answer 503 to everything (an outage)
	flaky  float64     // chance of answering 500 to a request while up

	mu       sync.Mutex
	accepted map[string]string // job id -> event type (the last accepted)
	hits     map[string]int    // event id -> accepted deliveries (more than 1 = a duplicate)
	badSigs  int
}

func (r *receiver) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	body, _ := io.ReadAll(req.Body)
	if r.down.Load() || rand.Float64() < r.flaky {
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if outbox.Verify(r.secret, req.Header.Get("X-Webhook-Signature"), body, time.Now(), time.Minute) != nil {
		r.badSigs++
	}
	var ev struct {
		ID   string `json:"id"`
		Type string `json:"type"`
		Data struct {
			JobID string `json:"job_id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &ev); err != nil || ev.ID != req.Header.Get("X-Webhook-Id") {
		r.badSigs++ // a malformed body or an id header that disagrees with the body is as bad as a bad signature
	}
	r.accepted[ev.Data.JobID] = ev.Type
	r.hits[ev.ID]++
}

// The headline property of the outbox: no event is lost. 300 jobs finish (some succeed, some dead-letter) through real
// workers while the receiver is flaky and goes fully DOWN for a while, and one relay claims a batch and dies without
// delivering it. Afterwards the receiver must have accepted exactly one event per job, with the right outcome, signed
// correctly; duplicates are allowed (at least once) and are counted, not forbidden.
func TestEventsSurviveReceiverOutageAndRelayCrash(t *testing.T) {
	e := newEnv(t, 40)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	rcv := &receiver{flaky: 0.15, accepted: map[string]string{}, hits: map[string]int{}}
	srv := httptest.NewServer(rcv)
	defer srv.Close()
	hooks := outbox.NewStore(e.pool, true)
	ep, err := hooks.Create(ctx, "acme", srv.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	rcv.secret = ep.Secret

	reg := worker.NewRegistry()
	_ = reg.Register("ok", func(context.Context, job.Job) error { return nil })
	_ = reg.Register("bad", func(context.Context, job.Job) error { return worker.Permanent(errors.New("nope")) })
	fleet := startFleet(t, e, 3, reg, nil)

	const n = 300
	want := map[string]string{} // job id -> expected event type
	for i := 0; i < n; i++ {
		typ, ev := "ok", "job.succeeded"
		if i%5 == 0 {
			typ, ev = "bad", "job.failed"
		}
		j := e.enqueue(t, job.NewJob{Type: typ, MaxAttempts: 1, EmitEvents: true})
		want[j.ID] = ev
	}
	eventually(t, 30*time.Second, "all jobs to finish", func() bool {
		var open int
		_ = e.pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE status NOT IN ('succeeded','failed')`).Scan(&open)
		return open == 0
	})
	stopFleet(t, fleet)

	// A relay that dies: it leases 40 rows (attempts+1, lease 800ms) and never delivers them.
	if _, err := e.pool.Exec(ctx, `
		UPDATE outbox SET attempts = attempts + 1, next_attempt_at = now() + interval '800 milliseconds'
		WHERE id IN (SELECT id FROM outbox ORDER BY id LIMIT 40)`); err != nil {
		t.Fatal(err)
	}

	cfg := outbox.DefaultConfig()
	cfg.AllowPrivate = true
	cfg.Poll = 10 * time.Millisecond
	cfg.Backoff = job.Backoff{Base: 20 * time.Millisecond, Cap: 200 * time.Millisecond}
	cfg.MaxAttempts = 1000 // an outage must not dead-letter anything in this test; dead-lettering has its own tests
	cfg.Timeout = 2 * time.Second
	cfg.Lease = 5 * time.Second
	var delivered, retried atomic.Int64
	obs := countingObserver{delivered: &delivered, retried: &retried}
	for i := 0; i < 2; i++ {
		go outbox.NewRelay(e.pool, cfg, quietLogger(), obs).Run(ctx)
	}

	rcv.down.Store(true) // full outage while the relays are running
	time.Sleep(700 * time.Millisecond)
	rcv.down.Store(false)

	eventually(t, 60*time.Second, "every event to be delivered", func() bool {
		var pending int
		_ = e.pool.QueryRow(ctx, `SELECT count(*) FROM outbox WHERE status <> 'delivered'`).Scan(&pending)
		return pending == 0
	})
	cancel()

	rcv.mu.Lock()
	defer rcv.mu.Unlock()
	if len(rcv.accepted) != n {
		t.Fatalf("the receiver accepted events for %d jobs, want %d", len(rcv.accepted), n)
	}
	for id, ev := range want {
		if rcv.accepted[id] != ev {
			t.Errorf("job %s: receiver has %q, want %q", id, rcv.accepted[id], ev)
		}
	}
	if rcv.badSigs != 0 {
		t.Errorf("%d deliveries had a bad signature or a malformed body", rcv.badSigs)
	}
	dups := 0
	for _, h := range rcv.hits {
		dups += h - 1
	}
	var dead int
	_ = e.pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox WHERE status = 'dead'`).Scan(&dead)
	if dead != 0 {
		t.Errorf("%d events dead-lettered", dead)
	}
	if retried.Load() == 0 {
		t.Error("no delivery was ever retried: the outage and the flaky receiver did not bite, so this test proved nothing")
	}
	t.Logf("%d events for %d jobs: %d attempts failed and were retried, %d duplicate deliveries accepted (at least once)", len(rcv.hits), n, retried.Load(), dups)
}

type countingObserver struct{ delivered, retried *atomic.Int64 }

func (c countingObserver) Delivered(result string, _ time.Duration) {
	switch result {
	case "ok":
		c.delivered.Add(1)
	case "retry":
		c.retried.Add(1)
	}
}
func (countingObserver) Swept(int)    {}
func (countingObserver) AckBatch(int) {}

// The enqueue side as the user would use it: the job and the caller's own row commit together.
func TestEnqueueTxThroughRealWorkers(t *testing.T) {
	e := newEnv(t, 20)
	ctx := context.Background()
	if _, err := e.pool.Exec(ctx, `CREATE TABLE orders (id int PRIMARY KEY, receipt_sent boolean NOT NULL DEFAULT false)`); err != nil {
		t.Fatal(err)
	}
	reg := worker.NewRegistry()
	_ = reg.Register("send-receipt", func(ctx context.Context, j job.Job) error {
		var p struct{ Order int }
		_ = json.Unmarshal(j.Payload, &p)
		_, err := e.pool.Exec(ctx, `UPDATE orders SET receipt_sent = true WHERE id = $1`, p.Order)
		return err
	})
	fleet := startFleet(t, e, 1, reg, nil)
	defer stopFleet(t, fleet)

	for i := 1; i <= 10; i++ {
		tx, err := e.pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO orders (id) VALUES ($1)`, i); err != nil {
			t.Fatal(err)
		}
		j, _, err := e.store.EnqueueTx(ctx, tx, job.NewJob{TenantID: "acme", Type: "send-receipt", Payload: json.RawMessage(fmt.Sprintf(`{"Order":%d}`, i))})
		if err != nil {
			t.Fatal(err)
		}
		if i%2 == 0 { // every second order fails after both writes: neither may survive
			_ = tx.Rollback(ctx)
			continue
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		e.store.Announce(j)
	}
	eventually(t, 10*time.Second, "the receipts of the committed orders", func() bool {
		var sent int
		_ = e.pool.QueryRow(ctx, `SELECT count(*) FROM orders WHERE receipt_sent`).Scan(&sent)
		return sent == 5
	})
	var orders, jobs int
	_ = e.pool.QueryRow(ctx, `SELECT count(*) FROM orders`).Scan(&orders)
	_ = e.pool.QueryRow(ctx, `SELECT count(*) FROM jobs`).Scan(&jobs)
	if orders != 5 || jobs != 5 {
		t.Fatalf("orders=%d jobs=%d, want 5 and 5: rolled-back orders must leave no job", orders, jobs)
	}
}
