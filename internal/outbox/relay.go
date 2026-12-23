package outbox

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/vasistamagam/distributed-jobscheduler/internal/job"
)

// Config tunes the relay.
type Config struct {
	Poll        time.Duration // idle wait between claim attempts
	Batch       int           // most rows claimed per attempt
	Concurrency int           // deliveries in flight at once
	Lease       time.Duration // how long a claimed row is invisible to other relays; must exceed Timeout
	Timeout     time.Duration // per-request HTTP timeout
	MaxAttempts int           // deliveries before a row is dead-lettered
	Backoff     job.Backoff   // delay between attempts
	Retention   time.Duration // delivered and dead rows older than this are deleted
	// AllowPrivate lets deliveries reach loopback and private addresses (development and tests). Production
	// leaves it false: otherwise a tenant could point a webhook at the cluster's internal services or the cloud
	// metadata endpoint and read the answer back through delivery diagnostics (SSRF).
	AllowPrivate bool
	// SingleAcks turns off ack batching: every delivered row is its own UPDATE and commit. It exists as the baseline
	// the benchmark compares against and as an escape hatch; there is no reason to set it in production.
	SingleAcks bool
}

// DefaultConfig is what the scheduler binary runs with unless the environment says otherwise.
func DefaultConfig() Config {
	return Config{
		Poll: time.Second, Batch: 50, Concurrency: 32,
		Lease: 30 * time.Second, Timeout: 10 * time.Second, MaxAttempts: 10,
		Backoff:   job.Backoff{Base: 10 * time.Second, Cap: time.Hour, Rand: nil},
		Retention: 7 * 24 * time.Hour,
	}
}

// Observer receives relay events for metrics. Optional.
type Observer interface {
	// Delivered reports one delivery attempt: result is ok, retry or dead, or superseded when the row had moved
	// on (another relay re-claimed it) so this attempt's failure was not recorded.
	Delivered(result string, d time.Duration)
	Swept(n int)
	// AckBatch reports how many delivered rows one batched ack wrote.
	AckBatch(n int)
}

type nopObserver struct{}

func (nopObserver) Delivered(string, time.Duration) {}
func (nopObserver) Swept(int)                       {}
func (nopObserver) AckBatch(int)                    {}

// Relay claims due outbox rows and delivers them. Run any number of relays against one database: SKIP LOCKED
// gives each its own rows, exactly as workers share jobs.
type Relay struct {
	pool   *pgxpool.Pool
	cfg    Config
	client *http.Client
	log    *slog.Logger
	obs    Observer
	now    func() time.Time      // wall clock for the signature timestamp only; every scheduling decision uses the database clock
	acks   atomic.Pointer[acker] // set while Run is running; nil means every ack is its own statement
}

// NewRelay builds a Relay. obs may be nil.
func NewRelay(pool *pgxpool.Pool, cfg Config, log *slog.Logger, obs Observer) *Relay {
	if obs == nil {
		obs = nopObserver{}
	}
	if cfg.Batch < 1 {
		cfg.Batch = 1
	}
	if cfg.Concurrency < 1 {
		cfg.Concurrency = 1
	}
	if cfg.Lease <= cfg.Timeout { // a lease shorter than the request would let a second relay deliver the same row concurrently
		cfg.Lease = cfg.Timeout + 5*time.Second
	}
	return &Relay{pool: pool, cfg: cfg, client: newHTTPClient(cfg), log: log, obs: obs, now: time.Now}
}

// newHTTPClient builds the client deliveries use. Every choice here closes an SSRF path:
//   - the dial-time address check (see blockedAddr) sees the IP the connection will really use, after DNS;
//   - Proxy is nil, so HTTP(S)_PROXY in the environment cannot route the request around that check;
//   - redirects are not followed (a 3xx is a failure): a public URL could otherwise bounce to an internal one.
func newHTTPClient(cfg Config) *http.Client {
	d := &net.Dialer{Timeout: 5 * time.Second}
	if !cfg.AllowPrivate {
		d.Control = func(_, address string, _ syscall.RawConn) error { return checkAddr(address) }
	}
	return &http.Client{
		Timeout: cfg.Timeout,
		Transport: &http.Transport{
			Proxy:               nil,
			DialContext:         d.DialContext,
			TLSHandshakeTimeout: 5 * time.Second,
			MaxIdleConns:        64,
			MaxIdleConnsPerHost: 4,
			IdleConnTimeout:     30 * time.Second,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// blockedPrefixes are address ranges a webhook must never reach, beyond what netip's helpers cover.
var blockedPrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),     // "this network"
	netip.MustParsePrefix("100.64.0.0/10"), // carrier-grade NAT, used for internal addressing by some clouds
}

// checkAddr rejects loopback, private (RFC 1918 and fc00::/7), link-local (this includes the 169.254.169.254
// cloud metadata address), multicast and unspecified addresses. address is the "ip:port" the dialer is about to
// connect to, after name resolution.
func checkAddr(address string) error {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("webhook dial: bad address %q", address)
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return fmt.Errorf("webhook dial: %q is not an IP address", host)
	}
	ip = ip.Unmap() // ::ffff:10.0.0.1 is 10.0.0.1
	if ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() ||
		ip.IsMulticast() || ip.IsUnspecified() {
		return fmt.Errorf("webhook dial: address %s is not allowed (private, loopback or link-local)", ip)
	}
	for _, p := range blockedPrefixes {
		if p.Contains(ip) {
			return fmt.Errorf("webhook dial: address %s is not allowed", ip)
		}
	}
	return nil
}

// claimed is a row this relay has leased.
type claimed struct {
	id       int64
	eventID  string
	typ      string
	payload  []byte
	attempts int
	url      string
	secret   string
}

// claim leases up to n due rows. Like the job claim it is ONE short statement: the durable claim is the pushed-out
// next_attempt_at, not an open transaction, so no connection is held while HTTP runs. attempts is incremented here,
// so a relay that dies mid-delivery still spends an attempt (an endpoint that always hangs cannot be retried forever).
func (r *Relay) claim(ctx context.Context, n int) ([]claimed, error) {
	rows, err := r.pool.Query(ctx, `
		WITH due AS (
		    SELECT id FROM outbox
		    WHERE status = 'pending' AND next_attempt_at <= now()
		    ORDER BY next_attempt_at, id
		    LIMIT $1
		    FOR UPDATE SKIP LOCKED)
		UPDATE outbox o SET attempts = o.attempts + 1, next_attempt_at = now() + make_interval(secs => $2::float8)
		FROM due, webhook_endpoints e
		WHERE o.id = due.id AND e.id = o.endpoint_id
		RETURNING o.id, o.event_id::text, o.event_type, o.payload::text, o.attempts, e.url, e.secret`,
		n, r.cfg.Lease.Seconds())
	if err != nil {
		return nil, fmt.Errorf("outbox claim: %w", err)
	}
	defer rows.Close()
	var out []claimed
	for rows.Next() {
		var c claimed
		var payload string
		if err := rows.Scan(&c.id, &c.eventID, &c.typ, &payload, &c.attempts, &c.url, &c.secret); err != nil {
			return nil, fmt.Errorf("outbox claim scan: %w", err)
		}
		c.payload = []byte(payload)
		out = append(out, c)
	}
	return out, rows.Err()
}

// Sign returns the X-Webhook-Signature value for a delivery: "t=<unix>,v1=<hex HMAC-SHA256(secret, t.body)>".
// The timestamp is inside the signed text so a captured request cannot be replayed with a fresh timestamp;
// receivers should reject timestamps older than a few minutes.
func Sign(secret string, ts time.Time, body []byte) string {
	return signWith(secret, strconv.FormatInt(ts.Unix(), 10), body)
}

// deliver POSTs one event and returns nil on a 2xx answer.
func (r *Relay) deliver(ctx context.Context, c claimed) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(c.payload))
	if err != nil {
		return fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "jobscheduler-webhooks/1")
	req.Header.Set("X-Webhook-Id", c.eventID) // stable across retries: deduplicate on it
	req.Header.Set("X-Webhook-Event", c.typ)
	req.Header.Set("X-Webhook-Attempt", strconv.Itoa(c.attempts))
	req.Header.Set("X-Webhook-Signature", Sign(c.secret, r.now(), c.payload))
	resp, err := r.client.Do(req)
	if err != nil {
		var ue *url.Error // drop the URL the tenant already knows; keep the cause (timeout, refused, blocked address)
		if errors.As(err, &ue) {
			err = ue.Err
		}
		return fmt.Errorf("post failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	// A little of the body helps the tenant debug their receiver; the rest is discarded. It is untrusted text:
	// bounded, valid UTF-8, one line.
	snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 200))
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10)) // let the connection be reused
	if resp.StatusCode/100 == 2 {
		return nil
	}
	msg := strings.Join(strings.Fields(strings.ToValidUTF8(string(snippet), "?")), " ")
	return fmt.Errorf("endpoint answered HTTP %d %s", resp.StatusCode, msg)
}

// finish records the outcome of one attempt. It returns the result label for metrics.
//
// Success is not fenced on attempts: if the endpoint answered 2xx the event WAS delivered, and recording that is
// right even when another relay has re-claimed the row meanwhile (its in-flight duplicate will find the row
// delivered and its own write will be a no-op). A failure IS fenced: a stale relay's failure must not reschedule
// or dead-letter a row that a newer attempt now owns or has already delivered.
func (r *Relay) finish(ctx context.Context, c claimed, derr error) (string, error) {
	if derr == nil {
		if a := r.acks.Load(); a != nil {
			return "ok", a.ack(ctx, c.id) // group commit: see acker.go
		}
		return "ok", ackDirect(ctx, r.pool, c.id)
	}
	dead := c.attempts >= r.cfg.MaxAttempts
	tag, err := r.pool.Exec(ctx, `
		UPDATE outbox SET last_error = $3,
		       status          = CASE WHEN $4 THEN 'dead' ELSE status END,
		       finished_at     = CASE WHEN $4 THEN now() END,
		       next_attempt_at = CASE WHEN $4 THEN next_attempt_at ELSE now() + make_interval(secs => $5::float8) END
		WHERE id = $1 AND attempts = $2 AND status = 'pending'`,
		c.id, c.attempts, truncate(derr.Error(), 500), dead, r.cfg.Backoff.Delay(c.attempts).Seconds())
	switch {
	case err != nil:
		return "retry", err
	case tag.RowsAffected() == 0:
		return "superseded", nil
	case dead:
		return "dead", nil
	}
	return "retry", nil
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return strings.ToValidUTF8(s[:n], "") + "..."
}

// attempt delivers one claimed row and records the result. It uses a context detached from shutdown: a SIGTERM
// should let an in-flight delivery finish and record its outcome (bounded by the HTTP timeout), not turn a
// success into a redelivery.
func (r *Relay) attempt(ctx context.Context, c claimed) {
	ctx = context.WithoutCancel(ctx)
	start := time.Now()
	derr := r.deliver(ctx, c)
	res, ferr := r.finish(ctx, c, derr)
	d := time.Since(start)
	r.obs.Delivered(res, d)
	switch {
	case ferr != nil:
		// The ack could not be written. The row stays leased and becomes due again when the lease runs out, so the
		// event is redelivered: this is the at-least-once window.
		r.log.Error("outbox: delivery outcome not recorded; it will be redelivered", "id", c.id, "err", ferr)
	case res == "dead":
		r.log.Warn("outbox: event dead-lettered", "id", c.id, "event_id", c.eventID, "attempts", c.attempts, "err", derr)
	case res == "retry":
		r.log.Info("outbox: delivery failed; will retry", "id", c.id, "event_id", c.eventID, "attempt", c.attempts, "err", derr)
	}
}

// Once claims and delivers one batch synchronously and returns how many rows it handled. Run uses the same code
// concurrently; Once exists so tests and tools can drive the relay deterministically.
func (r *Relay) Once(ctx context.Context) (int, error) {
	rows, err := r.claim(ctx, r.cfg.Batch)
	if err != nil {
		return 0, err
	}
	var wg sync.WaitGroup
	sem := make(chan struct{}, r.cfg.Concurrency)
	for _, c := range rows {
		sem <- struct{}{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			r.attempt(ctx, c)
		}()
	}
	wg.Wait()
	return len(rows), nil
}

// Run delivers until ctx ends, then waits for in-flight deliveries.
//
// Each pass first RESERVES delivery slots (blocking until at least one is free), then claims exactly that many rows.
// Reserving before claiming means a claimed row starts at once, so its lease cannot run out while it waits for a slot;
// and blocking for a slot, rather than sleeping when none is free, keeps every slot busy while work is queued. The first
// version slept a full poll interval whenever all slots were taken, which capped each relay at one batch per second
// (about 32 events/s for two relays in the chaos run, against 460/s in a benchmark whose 5 ms poll hid the problem).
// It sleeps only when the claim comes back short, meaning nothing more is due.
func (r *Relay) Run(ctx context.Context) {
	sem := make(chan struct{}, r.cfg.Concurrency)
	var wg sync.WaitGroup
	if !r.cfg.SingleAcks {
		a := newAcker(r.pool, r.obs.AckBatch)
		r.acks.Store(a)
		// Deferred BEFORE wg.Wait so it runs AFTER it: in-flight deliveries still need the acker to record their result.
		defer func() { r.acks.Store(nil); a.stop() }()
	}
	defer wg.Wait()

	sweepAt := time.Time{}
	for ctx.Err() == nil {
		if time.Since(sweepAt) >= time.Minute {
			sweepAt = time.Now()
			r.sweep(ctx)
		}
		// Reserve one slot (waiting if need be), then as many more as are free right now, up to a batch.
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			return
		}
		want := 1
	more:
		for want < r.cfg.Batch {
			select {
			case sem <- struct{}{}:
				want++
			default:
				break more
			}
		}
		rows, err := r.claim(ctx, want)
		if err != nil && ctx.Err() == nil {
			r.log.Error("outbox claim failed", "err", err)
		}
		for i := len(rows); i < want; i++ {
			<-sem // release the slots that found no row
		}
		for _, c := range rows {
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-sem }()
				r.attempt(ctx, c)
			}()
		}
		if len(rows) == want {
			continue // a full claim: more is probably due
		}
		select {
		case <-ctx.Done():
		case <-time.After(r.cfg.Poll):
		}
	}
}

// sweep deletes delivered and dead rows older than the retention period, in small batches (short locks, small WAL
// bursts), like the job retention reaper.
func (r *Relay) sweep(ctx context.Context) {
	for ctx.Err() == nil {
		tag, err := r.pool.Exec(ctx, `
			DELETE FROM outbox WHERE id IN (
			    SELECT id FROM outbox
			    WHERE status IN ('delivered', 'dead') AND finished_at < now() - make_interval(secs => $1::float8)
			    LIMIT 1000
			    FOR UPDATE SKIP LOCKED)`, r.cfg.Retention.Seconds())
		if err != nil {
			if ctx.Err() == nil {
				r.log.Error("outbox retention sweep failed", "err", err)
			}
			return
		}
		n := int(tag.RowsAffected())
		if n > 0 {
			r.obs.Swept(n)
		}
		if n < 1000 {
			return
		}
	}
}
