// Package outbox delivers job lifecycle events to tenant webhooks: the transactional outbox pattern.
//
// Writing side: a trigger (migration 000009) inserts an outbox row in the same transaction as the job's terminal
// status change, so an event exists if and only if the change committed. Reading side: Relay claims due rows,
// POSTs them, and retries with backoff until the endpoint answers 2xx or the attempts run out. Delivery is AT
// LEAST ONCE: a relay that dies after the endpoint answered but before the ack is written redelivers, so
// consumers deduplicate on the event id. See docs/DESIGN.md section 23.
package outbox

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	// ErrInvalid wraps a rejected endpoint registration (bad URL, unknown event type).
	ErrInvalid = errors.New("invalid webhook endpoint")
	// ErrLimit means the tenant already has MaxEndpoints endpoints.
	ErrLimit = errors.New("webhook endpoint limit reached")
	// ErrNotFound means no such endpoint for this tenant (also returned for other tenants' endpoints).
	ErrNotFound = errors.New("webhook endpoint not found")
)

// MaxEndpoints bounds fan-out: every emitting job's terminal transition inserts one row per endpoint.
const MaxEndpoints = 10

// EventTypes are the events a job can emit, one per terminal status.
var EventTypes = []string{"job.succeeded", "job.failed", "job.dead", "job.cancelled"}

// Endpoint is a registered webhook receiver.
type Endpoint struct {
	ID        string    `json:"id"`
	URL       string    `json:"url"`
	Events    []string  `json:"events"` // empty: every event type
	Enabled   bool      `json:"enabled"`
	CreatedAt time.Time `json:"created_at"`
	// Secret is set only in the response to creation. It signs deliveries and is never shown again.
	Secret string `json:"secret,omitempty"`
}

// Delivery is one outbox row as the API reports it.
type Delivery struct {
	ID            int64      `json:"id"`
	EventID       string     `json:"event_id"`
	EventType     string     `json:"event_type"`
	JobID         string     `json:"job_id"`
	Status        string     `json:"status"` // pending, delivered or dead
	Attempts      int        `json:"attempts"`
	LastError     *string    `json:"last_error,omitempty"`
	CreatedAt     time.Time  `json:"created_at"`
	NextAttemptAt time.Time  `json:"next_attempt_at"`
	FinishedAt    *time.Time `json:"finished_at,omitempty"`
}

// Store manages endpoints and reads deliveries. The relay has its own methods on Relay.
type Store struct {
	pool         *pgxpool.Pool
	allowPrivate bool
}

// NewStore returns a Store. allowPrivate permits http:// and private or loopback hosts in endpoint URLs
// (development and tests); production leaves it false.
func NewStore(pool *pgxpool.Pool, allowPrivate bool) *Store {
	return &Store{pool: pool, allowPrivate: allowPrivate}
}

// ValidateURL checks a registration URL. This is the early, friendly check; the real SSRF defence is the
// dial-time check in the relay's HTTP client, because a hostname that resolves to a public address today may
// resolve to a private one tomorrow (DNS rebinding).
func ValidateURL(raw string, allowPrivate bool) error {
	if len(raw) > 2048 {
		return fmt.Errorf("%w: url is longer than 2048 characters", ErrInvalid)
	}
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return fmt.Errorf("%w: url is not a valid absolute URL", ErrInvalid)
	}
	switch {
	case u.Scheme != "https" && (!allowPrivate || u.Scheme != "http"):
		return fmt.Errorf("%w: url must use https", ErrInvalid)
	case u.User != nil:
		return fmt.Errorf("%w: url must not contain credentials", ErrInvalid)
	case u.Fragment != "":
		return fmt.Errorf("%w: url must not contain a fragment", ErrInvalid)
	}
	return nil
}

func newSecret() (string, error) {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("webhook secret: %w", err)
	}
	return "whsec_" + hex.EncodeToString(b[:]), nil
}

// Create registers an endpoint and returns it with its signing secret (the only time it is visible). events may
// be empty (all events).
func (s *Store) Create(ctx context.Context, tenantID, rawURL string, events []string) (Endpoint, error) {
	if err := ValidateURL(rawURL, s.allowPrivate); err != nil {
		return Endpoint{}, err
	}
	for _, e := range events {
		if !slices.Contains(EventTypes, e) {
			return Endpoint{}, fmt.Errorf("%w: unknown event type %q (known: %s)", ErrInvalid, e, strings.Join(EventTypes, ", "))
		}
	}
	if events == nil {
		events = []string{}
	}
	secret, err := newSecret()
	if err != nil {
		return Endpoint{}, err
	}
	// The cap is checked inside the INSERT, so there is no window between counting and inserting. Two concurrent
	// creations can still both pass at count 9 (READ COMMITTED); the cap bounds fan-out, it is not a quota.
	ep := Endpoint{URL: rawURL, Events: events, Enabled: true, Secret: secret}
	err = s.pool.QueryRow(ctx, `
		INSERT INTO webhook_endpoints (tenant_id, url, secret, events)
		SELECT $1, $2, $3, $4 WHERE (SELECT count(*) FROM webhook_endpoints WHERE tenant_id = $1) < $5
		RETURNING id::text, created_at`, tenantID, rawURL, secret, events, MaxEndpoints).Scan(&ep.ID, &ep.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Endpoint{}, ErrLimit
	}
	if err != nil {
		return Endpoint{}, fmt.Errorf("create webhook endpoint: %w", err)
	}
	return ep, nil
}

const endpointColumns = `id::text, url, events, enabled, created_at`

func scanEndpoint(row pgx.Row) (Endpoint, error) {
	var e Endpoint
	err := row.Scan(&e.ID, &e.URL, &e.Events, &e.Enabled, &e.CreatedAt)
	return e, err
}

// isInvalidUUID reports Postgres error 22P02, which a malformed id produces: treated as "not found".
func isInvalidUUID(err error) bool {
	var pe interface{ SQLState() string }
	return errors.As(err, &pe) && pe.SQLState() == "22P02"
}

// Get returns one endpoint (without its secret), scoped to the tenant.
func (s *Store) Get(ctx context.Context, tenantID, id string) (Endpoint, error) {
	e, err := scanEndpoint(s.pool.QueryRow(ctx,
		`SELECT `+endpointColumns+` FROM webhook_endpoints WHERE id = $1 AND tenant_id = $2`, id, tenantID))
	switch {
	case errors.Is(err, pgx.ErrNoRows), err != nil && isInvalidUUID(err):
		return Endpoint{}, ErrNotFound
	case err != nil:
		return Endpoint{}, fmt.Errorf("get webhook endpoint: %w", err)
	}
	return e, nil
}

// List returns the tenant's endpoints, oldest first.
func (s *Store) List(ctx context.Context, tenantID string) ([]Endpoint, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT `+endpointColumns+` FROM webhook_endpoints WHERE tenant_id = $1 ORDER BY created_at, id`, tenantID)
	if err != nil {
		return nil, fmt.Errorf("list webhook endpoints: %w", err)
	}
	defer rows.Close()
	out := []Endpoint{}
	for rows.Next() {
		e, err := scanEndpoint(rows)
		if err != nil {
			return nil, fmt.Errorf("list webhook endpoints scan: %w", err)
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// SetEnabled turns an endpoint on or off. Off stops NEW events being written for it (the trigger checks
// enabled); events already written are still delivered.
func (s *Store) SetEnabled(ctx context.Context, tenantID, id string, enabled bool) (Endpoint, error) {
	e, err := scanEndpoint(s.pool.QueryRow(ctx,
		`UPDATE webhook_endpoints SET enabled = $3 WHERE id = $1 AND tenant_id = $2 RETURNING `+endpointColumns,
		id, tenantID, enabled))
	switch {
	case errors.Is(err, pgx.ErrNoRows), err != nil && isInvalidUUID(err):
		return Endpoint{}, ErrNotFound
	case err != nil:
		return Endpoint{}, fmt.Errorf("update webhook endpoint: %w", err)
	}
	return e, nil
}

// Delete removes an endpoint. Its undelivered and past events go with it (ON DELETE CASCADE).
func (s *Store) Delete(ctx context.Context, tenantID, id string) error {
	tag, err := s.pool.Exec(ctx, `DELETE FROM webhook_endpoints WHERE id = $1 AND tenant_id = $2`, id, tenantID)
	switch {
	case err != nil && isInvalidUUID(err):
		return ErrNotFound
	case err != nil:
		return fmt.Errorf("delete webhook endpoint: %w", err)
	case tag.RowsAffected() == 0:
		return ErrNotFound
	}
	return nil
}

// Deliveries lists an endpoint's most recent deliveries, newest first, optionally only those in one status
// (pending, delivered or dead). limit is capped at 200.
func (s *Store) Deliveries(ctx context.Context, tenantID, endpointID, status string, limit int) ([]Delivery, error) {
	if _, err := s.Get(ctx, tenantID, endpointID); err != nil { // 404 first, and the tenant check
		return nil, err
	}
	if limit < 1 || limit > 200 {
		limit = 50
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id, event_id::text, event_type, job_id::text, status, attempts, last_error, created_at, next_attempt_at, finished_at
		FROM outbox WHERE endpoint_id = $1 AND ($2 = '' OR status = $2)
		ORDER BY id DESC LIMIT $3`, endpointID, status, limit)
	if err != nil {
		return nil, fmt.Errorf("list deliveries: %w", err)
	}
	defer rows.Close()
	out := []Delivery{}
	for rows.Next() {
		var d Delivery
		if err := rows.Scan(&d.ID, &d.EventID, &d.EventType, &d.JobID, &d.Status, &d.Attempts, &d.LastError,
			&d.CreatedAt, &d.NextAttemptAt, &d.FinishedAt); err != nil {
			return nil, fmt.Errorf("list deliveries scan: %w", err)
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

// Redrive puts every dead delivery of the endpoint back to pending with a fresh attempt budget, and returns how
// many it moved. Use it after fixing the receiver.
func (s *Store) Redrive(ctx context.Context, tenantID, endpointID string) (int64, error) {
	if _, err := s.Get(ctx, tenantID, endpointID); err != nil {
		return 0, err
	}
	tag, err := s.pool.Exec(ctx, `
		UPDATE outbox SET status = 'pending', attempts = 0, next_attempt_at = now(), finished_at = NULL
		WHERE endpoint_id = $1 AND status = 'dead'`, endpointID)
	if err != nil {
		return 0, fmt.Errorf("redrive deliveries: %w", err)
	}
	return tag.RowsAffected(), nil
}

// Depth is a snapshot for metrics.
type Depth struct {
	Pending   int64         // events written and not yet delivered (includes ones waiting out a retry backoff)
	Dead      int64         // events that ran out of attempts
	OldestDue time.Duration // how long the longest-waiting DUE event has waited: relay lag (0 when none is due)
}

// Depth returns queue-depth style numbers for the outbox.
func (s *Store) Depth(ctx context.Context) (Depth, error) {
	var d Depth
	var secs float64
	err := s.pool.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE status = 'pending'),
		       count(*) FILTER (WHERE status = 'dead'),
		       COALESCE(EXTRACT(EPOCH FROM (now() - min(next_attempt_at) FILTER (WHERE status = 'pending' AND next_attempt_at <= now()))), 0)::float8
		FROM outbox WHERE status IN ('pending', 'dead')`).Scan(&d.Pending, &d.Dead, &secs)
	if err != nil {
		return Depth{}, fmt.Errorf("outbox depth: %w", err)
	}
	d.OldestDue = time.Duration(secs * float64(time.Second))
	return d, nil
}
