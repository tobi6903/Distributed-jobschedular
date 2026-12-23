package outbox

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/vasistamagam/distributed-jobscheduler/internal/testdb"
)

// seedPending inserts n pending outbox rows for one endpoint and returns their ids.
func seedPending(t *testing.T, pool *pgxpool.Pool, n int) []int64 {
	t.Helper()
	ctx := context.Background()
	ep, err := NewStore(pool, true).Create(ctx, "acme", "https://example.com/hook", nil)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := pool.Query(ctx, `
		INSERT INTO outbox (endpoint_id, tenant_id, event_type, job_id, payload)
		SELECT $1, 'acme', 'job.succeeded', gen_random_uuid(), '{}'::jsonb FROM generate_series(1, $2)
		RETURNING id`, ep.ID, n)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	return ids
}

func delivered(t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox WHERE status = 'delivered'`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// TestAckerCoalescesWhatArrivesDuringAWrite proves the group commit: while one write is in flight, later acks queue
// and are written together in ONE statement afterwards. The first write is held open by a row lock taken in another
// transaction, which makes the "in flight" window deterministic instead of a timing guess.
func TestAckerCoalescesWhatArrivesDuringAWrite(t *testing.T) {
	pool := testdb.New(t, 20)
	ctx := context.Background()
	ids := seedPending(t, pool, 10)

	var mu sync.Mutex
	var sizes []int
	a := newAcker(pool, func(n int) { mu.Lock(); sizes = append(sizes, n); mu.Unlock() })
	defer a.stop()

	// Hold row ids[0] so the first flush (which contains it) blocks.
	hold, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := hold.Exec(ctx, `SELECT 1 FROM outbox WHERE id = $1 FOR UPDATE`, ids[0]); err != nil {
		t.Fatal(err)
	}

	errs := make(chan error, len(ids))
	go func() { errs <- a.ack(ctx, ids[0]) }()
	// Wait until the first flush is really blocked on the lock, not merely scheduled.
	deadline := time.Now().Add(10 * time.Second)
	for {
		var waiting int
		_ = pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock' AND query LIKE '%UPDATE outbox SET status = ''delivered''%'`).Scan(&waiting)
		if waiting == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("first flush never blocked on the row lock")
		}
		time.Sleep(5 * time.Millisecond)
	}

	var started atomic.Int32
	for _, id := range ids[1:] {
		go func() { started.Add(1); errs <- a.ack(ctx, id) }()
	}
	for started.Load() < int32(len(ids)-1) {
		time.Sleep(time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond) // let each reach its blocked send on the channel

	if err := hold.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	for range ids {
		if err := <-errs; err != nil {
			t.Fatalf("ack: %v", err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(sizes) != 2 || sizes[0] != 1 || sizes[1] != 9 {
		t.Fatalf("flush sizes = %v, want [1 9] (one lone write, then everything that queued behind it in one)", sizes)
	}
	if got := delivered(t, pool); got != 10 {
		t.Fatalf("delivered rows = %d, want 10", got)
	}
}

func TestAckerAnIdleAckIsWrittenAtOnce(t *testing.T) {
	pool := testdb.New(t, 20)
	ids := seedPending(t, pool, 1)
	a := newAcker(pool, nil)
	defer a.stop()

	start := time.Now()
	if err := a.ack(context.Background(), ids[0]); err != nil {
		t.Fatal(err)
	}
	// No linger timer: a lone ack must not wait to fill a batch. (A generous bound; the point is "not seconds".)
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("lone ack took %v", d)
	}
	if delivered(t, pool) != 1 {
		t.Fatal("row not delivered")
	}
}

func TestAckerAfterStopWritesDirectly(t *testing.T) {
	pool := testdb.New(t, 20)
	ids := seedPending(t, pool, 1)
	a := newAcker(pool, nil)
	a.stop()
	a.stop() // idempotent
	if err := a.ack(context.Background(), ids[0]); err != nil {
		t.Fatalf("ack after stop: %v", err)
	}
	if delivered(t, pool) != 1 {
		t.Fatal("a late finisher's ack was lost")
	}
}

// A batch-level failure reaches every waiter (each logs it and the row is redelivered after its lease), and the
// acker keeps serving afterwards.
func TestAckerBatchErrorReachesEveryWaiter(t *testing.T) {
	pool := testdb.New(t, 20)
	ids := seedPending(t, pool, 3)
	// A pool that is already closed fails every statement.
	dead := pool.Config().ConnConfig.ConnString()
	broken, err := pgxpool.New(context.Background(), dead)
	if err != nil {
		t.Fatal(err)
	}
	broken.Close()
	a := newAcker(broken, nil)
	defer a.stop()

	var wg sync.WaitGroup
	errs := make([]error, len(ids))
	for i, id := range ids {
		wg.Add(1)
		go func() { defer wg.Done(); errs[i] = a.ack(context.Background(), id) }()
	}
	wg.Wait()
	for i, e := range errs {
		if e == nil {
			t.Fatalf("waiter %d got no error from a failed batch", i)
		}
	}
	if delivered(t, pool) != 0 {
		t.Fatal("rows were marked delivered although the write failed")
	}
}

// A row that a duplicate attempt already delivered must not be disturbed, and its batch neighbours still land.
func TestAckerIgnoresRowsAlreadyDelivered(t *testing.T) {
	pool := testdb.New(t, 20)
	ctx := context.Background()
	ids := seedPending(t, pool, 2)
	if _, err := pool.Exec(ctx, `UPDATE outbox SET status = 'delivered', finished_at = now() - interval '1 hour' WHERE id = $1`, ids[0]); err != nil {
		t.Fatal(err)
	}
	a := newAcker(pool, nil)
	defer a.stop()
	for _, id := range ids {
		if err := a.ack(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	var old int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM outbox WHERE id = $1 AND finished_at < now() - interval '30 minutes'`, ids[0]).Scan(&old); err != nil {
		t.Fatal(err)
	}
	if old != 1 {
		t.Fatal("re-acking a delivered row rewrote its finished_at")
	}
	if delivered(t, pool) != 2 {
		t.Fatal("neighbour not delivered")
	}
}
