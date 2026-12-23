// Command failover checks what happens to the queue across a REAL Postgres primary failover: a streaming replica is
// promoted after the primary is killed. scripts/failover-verify.sh starts the two databases and performs the
// failover; this program runs the real Notifier, Listeners and Workers against a retargetable TCP proxy (standing in
// for the virtual IP / DNS name / proxy that moves in production), submits jobs continuously the whole time, and
// reports what the fleet did.
//
// It checks (exit status 1 if any fails):
//   - every job that was acknowledged AND survived into the new primary reaches `succeeded` (nothing stuck)
//   - every listener reports healthy again (it reconnected and its probe was delivered)
//   - after recovery, jobs are picked up by notification again, not by the (deliberately long) fallback poll
//
// It only reports, without failing, the jobs that were acknowledged by the old primary but are absent from the
// promoted standby: asynchronous replication can lose the last commits, and that is a property of the database
// setup, not of the queue.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/vasistamagam/distributed-jobscheduler/internal/job"
	"github.com/vasistamagam/distributed-jobscheduler/internal/migrate"
	"github.com/vasistamagam/distributed-jobscheduler/internal/queue"
	"github.com/vasistamagam/distributed-jobscheduler/internal/worker"
)

var t0 = time.Now()

func logf(format string, a ...any) {
	fmt.Printf("[%6.2fs] %s\n", time.Since(t0).Seconds(), fmt.Sprintf(format, a...))
}

// proxy forwards TCP to a target that can be switched. Switching closes every open connection (they point at the
// dead primary anyway), which is what clients see when a virtual IP moves.
type proxy struct {
	ln     net.Listener
	mu     sync.Mutex
	target string
	conns  map[net.Conn]struct{}
}

func newProxy(listen, target string) (*proxy, error) {
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		return nil, err
	}
	p := &proxy{ln: ln, target: target, conns: map[net.Conn]struct{}{}}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go p.serve(c)
		}
	}()
	return p, nil
}

func (p *proxy) serve(c net.Conn) {
	p.mu.Lock()
	target := p.target
	p.mu.Unlock()
	s, err := net.DialTimeout("tcp", target, time.Second)
	if err != nil {
		_ = c.Close()
		return
	}
	p.mu.Lock()
	p.conns[c], p.conns[s] = struct{}{}, struct{}{}
	p.mu.Unlock()
	done := make(chan struct{}, 2)
	cp := func(dst, src net.Conn) { _, _ = io.Copy(dst, src); done <- struct{}{} }
	go cp(s, c)
	go cp(c, s)
	<-done
	_ = c.Close()
	_ = s.Close()
	p.mu.Lock()
	delete(p.conns, c)
	delete(p.conns, s)
	p.mu.Unlock()
}

func (p *proxy) switchTo(target string) {
	p.mu.Lock()
	p.target = target
	for c := range p.conns {
		_ = c.Close()
	}
	p.mu.Unlock()
}

type submitted struct {
	id string
	at time.Time
}

func main() {
	listen := flag.String("listen", "127.0.0.1:55440", "proxy address the application connects to")
	primary := flag.String("primary", "127.0.0.1:55441", "primary, direct")
	standby := flag.String("standby", "127.0.0.1:55442", "standby, direct")
	switchFile := flag.String("switchfile", "/tmp/failover.switch", "when this file appears, the proxy is repointed to its contents")
	dur := flag.Duration("dur", 45*time.Second, "how long to keep submitting")
	every := flag.Duration("every", 100*time.Millisecond, "submit interval")
	fallback := flag.Duration("fallback", 30*time.Second, "worker fallback poll while listening (long on purpose: only hints or reconnect catch-up can explain a fast pickup)")
	noNotify := flag.Bool("no-notify", false, "VALIDATION ONLY: do not publish hints, to prove the notification check can fail")
	flag.Parse()
	_ = os.Remove(*switchFile)
	ctx := context.Background()
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))

	dsn := func(addr, db string) string {
		return (&url.URL{Scheme: "postgres", User: url.UserPassword("postgres", "postgres"), Host: addr, Path: "/" + db, RawQuery: "sslmode=disable"}).String()
	}
	// Setup on the primary, then wait for the standby to have it.
	adm, err := pgx.Connect(ctx, dsn(*primary, "postgres"))
	must(err)
	_, err = adm.Exec(ctx, `CREATE DATABASE fo`)
	must(err)
	_ = adm.Close(ctx)
	must(migrate.Up(ctx, dsn(*primary, "fo")))
	for i := 0; ; i++ {
		c, err := pgx.Connect(ctx, dsn(*standby, "fo"))
		if err == nil {
			_, qerr := c.Exec(ctx, `SELECT 1 FROM jobs LIMIT 0`)
			_ = c.Close(ctx)
			if qerr == nil {
				break
			}
		}
		if i > 100 {
			must(fmt.Errorf("standby never received the schema: %v", err))
		}
		time.Sleep(200 * time.Millisecond)
	}
	logf("schema is on both nodes")

	px, err := newProxy(*listen, *primary)
	must(err)
	appDSN := dsn(*listen, "fo")

	// The application side: producer with notifier, two workers each with its own listener.
	pool, err := queue.Connect(ctx, appDSN, 10, 30*time.Second)
	must(err)
	store := queue.New(pool)
	notifier := queue.NewNotifier(pool, 25*time.Millisecond, nil)
	if !*noNotify {
		store.SetNotifier(notifier)
	}

	var mu sync.Mutex
	runs := map[string]int{}
	pickup := map[string]time.Duration{}
	firstRun := map[string]time.Time{}
	reg := worker.NewRegistry()
	must(reg.Register("ping", func(_ context.Context, j job.Job) error {
		mu.Lock()
		defer mu.Unlock()
		runs[j.ID]++
		if _, ok := firstRun[j.ID]; !ok {
			firstRun[j.ID] = time.Now()
			pickup[j.ID] = j.PickupLatency
		}
		return nil
	}))
	wctx, stopWorkers := context.WithCancel(ctx)
	var listeners []*queue.Listener
	var wwg sync.WaitGroup
	var upMu sync.Mutex
	var firstUnhealthy, lastHealthy time.Time
	for i := 0; i < 2; i++ {
		i := i
		l := queue.NewListener(appDSN, nil, quiet, func(up bool) {
			upMu.Lock()
			defer upMu.Unlock()
			logf("listener %d healthy=%v", i, up)
			if !up && firstUnhealthy.IsZero() && !lastHealthy.IsZero() {
				firstUnhealthy = time.Now()
			}
			if up {
				lastHealthy = time.Now()
			}
		})
		go l.Run(wctx)
		listeners = append(listeners, l)
		wpool, err := queue.Connect(ctx, appDSN, 8, 30*time.Second)
		must(err)
		w := worker.New(queue.New(wpool), reg, worker.Config{
			ID: fmt.Sprintf("fo-w%d", i), Concurrency: 4, PollInterval: time.Second, Wake: l, FallbackPoll: *fallback,
			Lease: 5 * time.Second, HeartbeatInterval: time.Second, ShutdownGrace: 5 * time.Second, ReapInterval: time.Second,
		}, worker.WithLogger(quiet))
		wwg.Add(1)
		go func() { defer wwg.Done(); _ = w.Run(wctx) }()
	}
	for _, l := range listeners {
		for !l.Healthy() {
			time.Sleep(20 * time.Millisecond)
		}
	}
	logf("both listeners healthy; submitting for %v (a hint wakes workers; the fallback poll is %v)", *dur, *fallback)

	// Watch for the switch file written by the script after it promoted the standby.
	var switchedAt time.Time
	go func() {
		for {
			if b, err := os.ReadFile(*switchFile); err == nil && len(b) > 0 {
				px.switchTo(strings.TrimSpace(string(b)))
				mu.Lock()
				switchedAt = time.Now()
				mu.Unlock()
				logf("proxy repointed to %s", strings.TrimSpace(string(b)))
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
	}()

	var acked []submitted
	var failed int
	var firstErr time.Time
	var firstOKAfterErr time.Time
	end := time.Now().Add(*dur)
	for time.Now().Before(end) {
		sctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		j, _, err := store.Enqueue(sctx, job.NewJob{TenantID: "fo", Type: "ping", Payload: json.RawMessage(`{}`)})
		cancel()
		now := time.Now()
		if err != nil {
			failed++
			if firstErr.IsZero() {
				firstErr = now
				logf("first submit error: %v", trim(err))
			}
		} else {
			acked = append(acked, submitted{j.ID, now})
			if !firstErr.IsZero() && firstOKAfterErr.IsZero() {
				firstOKAfterErr = now
				logf("first successful submit after the outage")
			}
		}
		time.Sleep(*every)
	}
	logf("submitting done: %d acknowledged, %d failed; waiting for the queue to drain", len(acked), failed)

	// Drain on the new primary.
	check, err := pgx.Connect(ctx, dsn(*standby, "fo"))
	must(err)
	defer check.Close(ctx)
	var present, succeeded, notDone int
	deadline := time.Now().Add(90 * time.Second)
	ids := make([]string, len(acked))
	for i, a := range acked {
		ids[i] = a.id
	}
	for time.Now().Before(deadline) {
		must(check.QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE status='succeeded'), count(*) FILTER (WHERE status<>'succeeded') FROM jobs WHERE id::text = ANY($1)`, ids).
			Scan(&present, &succeeded, &notDone))
		if notDone == 0 {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	// Read listener health BEFORE stopping anything: cancelling the workers makes every listener report unhealthy,
	// so reading it afterwards races with shutdown (a first version of this check passed or failed on that race).
	allHealthy := true
	for _, l := range listeners {
		allHealthy = allHealthy && l.Healthy()
	}
	stopWorkers()
	wwg.Wait()
	notifier.Close()

	mu.Lock()
	defer mu.Unlock()
	lost := len(acked) - present
	dups, maxRuns := 0, 0
	for _, n := range runs {
		maxRuns = max(maxRuns, n)
		if n > 1 {
			dups++
		}
	}
	// Pickup latency of jobs submitted well after recovery.
	var after []time.Duration
	if !switchedAt.IsZero() {
		for _, a := range acked {
			if a.at.After(switchedAt.Add(8 * time.Second)) {
				if p, ok := pickup[a.id]; ok {
					after = append(after, p)
				}
			}
		}
	}
	sort.Slice(after, func(i, j int) bool { return after[i] < after[j] })
	fmt.Println("\n=== failover report ===")
	fmt.Printf("jobs acknowledged: %d   submit errors during the outage: %d\n", len(acked), failed)
	if !firstErr.IsZero() && !firstOKAfterErr.IsZero() {
		fmt.Printf("submit outage: %.1fs (first error to first success)\n", firstOKAfterErr.Sub(firstErr).Seconds())
	}
	fmt.Printf("acknowledged jobs present on the new primary: %d   absent (lost to asynchronous replication lag): %d\n", present, lost)
	fmt.Printf("of the present ones: succeeded %d, not finished %d; handler ran more than once for %d jobs (max %d runs; at-least-once)\n", succeeded, notDone, dups, maxRuns)
	if !firstUnhealthy.IsZero() {
		fmt.Printf("listeners: went unhealthy, and %s healthy again %.1fs after the proxy was repointed\n",
			map[bool]string{true: "all are", false: "NOT all are"}[allHealthy], lastHealthy.Sub(switchedAt).Seconds())
	}
	if len(after) > 0 {
		fmt.Printf("pickup latency of %d jobs submitted 8s+ after recovery: p50 %v, max %v (fallback poll is %v)\n",
			len(after), after[len(after)/2].Round(time.Millisecond), after[len(after)-1].Round(time.Millisecond), *fallback)
	}

	ok := true
	check2 := func(good bool, msg string) {
		if good {
			fmt.Println("  PASS ", msg)
		} else {
			fmt.Println("  FAIL ", msg)
			ok = false
		}
	}
	check2(failed > 0 && !firstOKAfterErr.IsZero(), "the failover really interrupted submits, and submits resumed")
	check2(notDone == 0, "every surviving acknowledged job reached succeeded")
	check2(allHealthy && !firstUnhealthy.IsZero(), "every listener went unhealthy during the outage and is healthy again")
	check2(len(after) >= 10 && after[len(after)/2] < 500*time.Millisecond, "after recovery jobs are picked up by notification again (p50 under 500 ms with a 30 s fallback poll)")
	if !ok {
		fmt.Println("FAILOVER CHECK FAILED")
		os.Exit(1)
	}
	fmt.Println("FAILOVER CHECK PASSED")
}

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "fatal:", err)
		os.Exit(2)
	}
}

func trim(err error) string {
	s := err.Error()
	if len(s) > 110 {
		s = s[:110] + "..."
	}
	return s
}
