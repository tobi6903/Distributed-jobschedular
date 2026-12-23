package metrics

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/vasistamagam/distributed-jobscheduler/internal/outbox"
)

// OutboxObserver adapts Metrics to outbox.Observer.
func (m *Metrics) OutboxObserver() *outboxObserver { return &outboxObserver{m} }

type outboxObserver struct{ m *Metrics }

func (o *outboxObserver) Delivered(result string, d time.Duration) {
	o.m.outboxSent.WithLabelValues(result).Inc()
	o.m.outboxTime.Observe(d.Seconds())
}

func (o *outboxObserver) Swept(n int) { o.m.outboxSwept.Add(float64(n)) }

func (o *outboxObserver) AckBatch(n int) { o.m.outboxAcks.Observe(float64(n)) }

// OutboxSource is what OutboxCollector reads.
type OutboxSource interface {
	Depth(ctx context.Context) (outbox.Depth, error)
}

// OutboxCollector exports the outbox backlog as gauges. Like QueueCollector it queries lazily on scrape with a short
// cache, and is enabled only on the scheduler leader so there is one series, not one per replica.
type OutboxCollector struct {
	src     OutboxSource
	log     *slog.Logger
	ttl     time.Duration
	enabled func() bool

	events *prometheus.Desc
	oldest *prometheus.Desc

	mu    sync.Mutex
	at    time.Time
	depth *outbox.Depth // nil until a query has succeeded
}

// NewOutboxCollector builds the collector. enabled may be nil (always on).
func NewOutboxCollector(src OutboxSource, log *slog.Logger, ttl time.Duration, enabled func() bool) *OutboxCollector {
	if enabled == nil {
		enabled = func() bool { return true }
	}
	return &OutboxCollector{
		src: src, log: log, ttl: ttl, enabled: enabled,
		events: prometheus.NewDesc(ns+"_outbox_events", "Outbox events by status: pending (not yet delivered, including ones waiting out a retry backoff) and dead (out of attempts).", []string{"status"}, nil),
		oldest: prometheus.NewDesc(ns+"_outbox_oldest_due_seconds", "How long the longest-waiting DUE event has waited for a relay: relay lag. 0 when nothing is due (events in retry backoff are not due).", nil, nil),
	}
}

func (c *OutboxCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.events
	ch <- c.oldest
}

func (c *OutboxCollector) Collect(ch chan<- prometheus.Metric) {
	if !c.enabled() {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if time.Since(c.at) > c.ttl {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		d, err := c.src.Depth(ctx)
		if err != nil {
			c.log.Error("outbox metrics query failed", "err", err)
		} else {
			c.depth = &d
		}
		c.at = time.Now()
	}
	if c.depth == nil {
		return // never had a successful query: export nothing rather than lie
	}
	ch <- prometheus.MustNewConstMetric(c.events, prometheus.GaugeValue, float64(c.depth.Pending), "pending")
	ch <- prometheus.MustNewConstMetric(c.events, prometheus.GaugeValue, float64(c.depth.Dead), "dead")
	ch <- prometheus.MustNewConstMetric(c.oldest, prometheus.GaugeValue, c.depth.OldestDue.Seconds())
}
