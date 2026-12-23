package outbox

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// acker coalesces the "delivered" writes of one relay into batches (group commit), the same idea as the worker's
// completion batching (internal/worker/completer.go).
//
// Why: every successful delivery used to commit its own UPDATE. A commit is an fsync, and the scheduler's pool is
// small (5), so pool size x commit latency capped one relay at about 475 events/s however many deliveries ran in
// parallel. Writing N acks in one statement pays for one commit.
//
// How: one flusher goroutine writes whatever has accumulated, then immediately whatever accumulated while that
// write was in flight. There is no timer, so a lone ack is written at once (an idle relay adds no latency) and under
// load the batch size adapts to the commit latency by itself. A delivery goroutine waits for its batch to commit
// before it frees its delivery slot, so the batch can never be larger than the relay's concurrency and shutdown
// draining behaves exactly as without batching.
//
// What it does NOT change: failures. A failed delivery is fenced on (id, attempts, status) and written alone; it
// is the rare path and the fence is per row. A batch-level error is returned to every waiter and each logs it; the
// rows stay leased and are redelivered when the lease runs out (the same at-least-once window as a single failed ack).
type acker struct {
	pool    *pgxpool.Pool
	onFlush func(size int)

	in      chan ackReq
	stopped chan struct{}
	wg      sync.WaitGroup
	once    sync.Once
}

type ackReq struct {
	id  int64
	res chan error // buffered(1): the flusher never blocks on a waiter
}

func newAcker(pool *pgxpool.Pool, onFlush func(int)) *acker {
	if onFlush == nil {
		onFlush = func(int) {}
	}
	a := &acker{pool: pool, onFlush: onFlush, in: make(chan ackReq), stopped: make(chan struct{})}
	a.wg.Add(1)
	go a.loop()
	return a
}

// ack marks one row delivered and returns once the batch holding it has committed. If the acker has been stopped it
// writes directly, so a late finisher is never stranded.
func (a *acker) ack(ctx context.Context, id int64) error {
	req := ackReq{id: id, res: make(chan error, 1)}
	select {
	case a.in <- req:
	case <-a.stopped:
		return ackDirect(ctx, a.pool, id)
	case <-ctx.Done():
		return ctx.Err()
	}
	// Once accepted, the flusher owns the request and always answers it.
	return <-req.res
}

// stop flushes what is pending and ends the loop. Safe to call more than once.
func (a *acker) stop() {
	a.once.Do(func() { close(a.stopped) })
	a.wg.Wait()
}

func (a *acker) loop() {
	defer a.wg.Done()
	for {
		var batch []ackReq
		select {
		case first := <-a.in:
			batch = append(batch, first)
		case <-a.stopped:
			return
		}
		// Take everything already waiting: it arrived while the previous write was in flight.
	drain:
		for {
			select {
			case r := <-a.in:
				batch = append(batch, r)
			default:
				break drain
			}
		}
		a.flush(batch)
	}
}

func (a *acker) flush(batch []ackReq) {
	ids := make([]int64, len(batch))
	for i, r := range batch {
		ids[i] = r.id
	}
	// Detached from shutdown: a delivery that happened must be recorded.
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	// Same predicate as ackDirect. Rows already delivered by a duplicate attempt are simply not matched.
	_, err := a.pool.Exec(ctx, `
		UPDATE outbox SET status = 'delivered', finished_at = now(), last_error = NULL
		WHERE id = ANY($1) AND status = 'pending'`, ids)
	if err != nil {
		err = fmt.Errorf("outbox ack batch of %d: %w", len(batch), err)
	}
	a.onFlush(len(batch))
	for _, r := range batch {
		r.res <- err
	}
}

// ackDirect records one delivery with its own statement: the path for Once, for tests, and for an acker that has stopped.
// Success is not fenced on attempts: a 2xx answer means the event WAS delivered, even if another relay has re-claimed
// the row meanwhile (its in-flight duplicate will find the row delivered and match nothing).
func ackDirect(ctx context.Context, pool *pgxpool.Pool, id int64) error {
	_, err := pool.Exec(ctx, `
		UPDATE outbox SET status = 'delivered', finished_at = now(), last_error = NULL
		WHERE id = $1 AND status = 'pending'`, id)
	return err
}
