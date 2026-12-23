package config

import (
	"log/slog"
	"strings"
	"testing"
	"time"
)

func env(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

func TestLoadWorkerDefaults(t *testing.T) {
	c, err := LoadWorker(env(map[string]string{"DATABASE_URL": "postgres://x"}))
	if err != nil {
		t.Fatal(err)
	}
	if c.Concurrency != 10 || c.Lease != 30*time.Second || c.Retention != 7*24*time.Hour ||
		len(c.Queues) != 1 || c.Queues[0] != "default" || c.MetricsAddr != ":9100" || c.LogLevel != slog.LevelInfo {
		t.Fatalf("%+v", c)
	}
}

func TestLoadWorkerOverrides(t *testing.T) {
	c, err := LoadWorker(env(map[string]string{
		"DATABASE_URL": "postgres://x", "WORKER_QUEUES": "critical, default ,", "WORKER_CONCURRENCY": "50",
		"WORKER_LEASE": "10s", "LOG_LEVEL": "DEBUG",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Queues) != 2 || c.Queues[0] != "critical" || c.Queues[1] != "default" ||
		c.Concurrency != 50 || c.Lease != 10*time.Second || c.LogLevel != slog.LevelDebug {
		t.Fatalf("%+v", c)
	}
}

func TestLoadWorkerCompleteBatching(t *testing.T) {
	c, err := LoadWorker(env(map[string]string{"DATABASE_URL": "x"}))
	if err != nil || c.CompleteBatch || c.CompleteBatchLinger != 0 || c.CompleteBatchMax != 0 {
		t.Fatalf("must be off by default: %+v %v", c, err)
	}
	c, err = LoadWorker(env(map[string]string{"DATABASE_URL": "x", "WORKER_COMPLETE_BATCH": "true",
		"WORKER_COMPLETE_BATCH_LINGER": "5ms", "WORKER_COMPLETE_BATCH_MAX": "64"}))
	if err != nil || !c.CompleteBatch || c.CompleteBatchLinger != 5*time.Millisecond || c.CompleteBatchMax != 64 {
		t.Fatalf("%+v %v", c, err)
	}
	if _, err = LoadWorker(env(map[string]string{"DATABASE_URL": "x", "WORKER_COMPLETE_BATCH": "maybe"})); err == nil ||
		!strings.Contains(err.Error(), "WORKER_COMPLETE_BATCH") {
		t.Fatalf("a bad boolean must be reported: %v", err)
	}
}

func TestLoadNotify(t *testing.T) {
	// Off by default everywhere: enabling it is a deliberate rollout (workers first, then producers).
	w, err := LoadWorker(env(map[string]string{"DATABASE_URL": "x"}))
	if err != nil || w.Notify || w.NotifyFallbackPoll != 0 {
		t.Fatalf("worker must default to polling only: %+v %v", w, err)
	}
	a, err := LoadAPI(env(map[string]string{"DATABASE_URL": "x"}))
	if err != nil || a.Notify || a.NotifyWindow != 25*time.Millisecond {
		t.Fatalf("api defaults: %+v %v", a, err)
	}
	sc, err := LoadScheduler(env(map[string]string{"DATABASE_URL": "x"}))
	if err != nil || sc.Notify || sc.NotifyWindow != 25*time.Millisecond {
		t.Fatalf("scheduler defaults: %+v %v", sc, err)
	}

	if w.NotifyWindow != 25*time.Millisecond {
		t.Fatalf("worker notify window default = %v, want 25ms", w.NotifyWindow)
	}
	w, err = LoadWorker(env(map[string]string{"DATABASE_URL": "x", "WORKER_NOTIFY": "true", "WORKER_NOTIFY_FALLBACK_POLL": "10s", "NOTIFY_WINDOW": "40ms"}))
	if err != nil || !w.Notify || w.NotifyFallbackPoll != 10*time.Second || w.NotifyWindow != 40*time.Millisecond {
		t.Fatalf("%+v %v", w, err)
	}
	a, err = LoadAPI(env(map[string]string{"DATABASE_URL": "x", "NOTIFY": "true", "NOTIFY_WINDOW": "50ms"}))
	if err != nil || !a.Notify || a.NotifyWindow != 50*time.Millisecond {
		t.Fatalf("%+v %v", a, err)
	}
	sc, err = LoadScheduler(env(map[string]string{"DATABASE_URL": "x", "NOTIFY": "1"}))
	if err != nil || !sc.Notify {
		t.Fatalf("%+v %v", sc, err)
	}
	if _, err = LoadWorker(env(map[string]string{"DATABASE_URL": "x", "WORKER_NOTIFY_FALLBACK_POLL": "-5s"})); err == nil ||
		!strings.Contains(err.Error(), "WORKER_NOTIFY_FALLBACK_POLL") {
		t.Fatalf("a negative fallback poll must be rejected: %v", err)
	}
	if _, err = LoadAPI(env(map[string]string{"DATABASE_URL": "x", "NOTIFY": "sometimes"})); err == nil ||
		!strings.Contains(err.Error(), "NOTIFY") {
		t.Fatalf("a bad boolean must be reported: %v", err)
	}
}

func TestLoadErrors(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
		load func(func(string) string) error
		want []string
	}{
		{"missing db", map[string]string{}, func(g func(string) string) error { _, e := LoadWorker(g); return e }, []string{"DATABASE_URL is required"}},
		{"bad duration", map[string]string{"DATABASE_URL": "x", "WORKER_LEASE": "soon"}, func(g func(string) string) error { _, e := LoadWorker(g); return e }, []string{"WORKER_LEASE"}},
		{"bad int", map[string]string{"DATABASE_URL": "x", "WORKER_CONCURRENCY": "lots"}, func(g func(string) string) error { _, e := LoadWorker(g); return e }, []string{"WORKER_CONCURRENCY"}},
		{"zero concurrency", map[string]string{"DATABASE_URL": "x", "WORKER_CONCURRENCY": "0"}, func(g func(string) string) error { _, e := LoadWorker(g); return e }, []string{">= 1"}},
		{"heartbeat >= lease", map[string]string{"DATABASE_URL": "x", "WORKER_LEASE": "5s", "WORKER_HEARTBEAT_INTERVAL": "5s"}, func(g func(string) string) error { _, e := LoadWorker(g); return e }, []string{"less than"}},
		{"bad log level", map[string]string{"DATABASE_URL": "x", "LOG_LEVEL": "loud"}, func(g func(string) string) error { _, e := LoadAPI(g); return e }, []string{"LOG_LEVEL"}},
		{"reports all errors at once", map[string]string{"WORKER_LEASE": "x", "WORKER_CONCURRENCY": "y"}, func(g func(string) string) error { _, e := LoadWorker(g); return e }, []string{"DATABASE_URL", "WORKER_LEASE", "WORKER_CONCURRENCY"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.load(env(tt.env))
			if err == nil {
				t.Fatal("expected error")
			}
			for _, w := range tt.want {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("error %q should mention %q", err, w)
				}
			}
		})
	}
}

func TestLoadAPIAndScheduler(t *testing.T) {
	a, err := LoadAPI(env(map[string]string{"DATABASE_URL": "x", "HTTP_ADDR": ":9"}))
	if err != nil || a.Addr != ":9" || a.ShutdownDelay != 5*time.Second {
		t.Fatalf("%+v %v", a, err)
	}
	s, err := LoadScheduler(env(map[string]string{"DATABASE_URL": "x"}))
	if err != nil || s.Tick != time.Second || s.MetricsAddr != ":9101" {
		t.Fatalf("%+v %v", s, err)
	}
}

func TestLoadOutbox(t *testing.T) {
	s, err := LoadScheduler(env(map[string]string{"DATABASE_URL": "x"}))
	if err != nil || !s.OutboxRelay || s.OutboxConcurrency != 32 || s.OutboxMaxAttempts != 10 ||
		s.OutboxTimeout != 10*time.Second || s.WebhookAllowPrivate {
		t.Fatalf("defaults: %+v %v", s, err)
	}
	s, err = LoadScheduler(env(map[string]string{"DATABASE_URL": "x", "OUTBOX_RELAY": "false", "OUTBOX_POLL": "0s"}))
	if err != nil || s.OutboxRelay {
		t.Fatalf("a disabled relay is not validated: %+v %v", s, err)
	}
	for name, vars := range map[string]map[string]string{
		"zero poll":            {"OUTBOX_POLL": "0s"},
		"zero concurrency":     {"OUTBOX_CONCURRENCY": "0"},
		"zero attempts":        {"OUTBOX_MAX_ATTEMPTS": "0"},
		"cap below base":       {"OUTBOX_BACKOFF_BASE": "1m", "OUTBOX_BACKOFF_CAP": "1s"},
		"zero timeout":         {"OUTBOX_TIMEOUT": "0s"},
		"unparsable duration":  {"OUTBOX_TIMEOUT": "soon"},
		"unparsable allowance": {"WEBHOOK_ALLOW_PRIVATE": "maybe"},
	} {
		vars["DATABASE_URL"] = "x"
		if _, err := LoadScheduler(env(vars)); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
	a, err := LoadAPI(env(map[string]string{"DATABASE_URL": "x", "WEBHOOK_ALLOW_PRIVATE": "true"}))
	if err != nil || !a.WebhookAllowPrivate {
		t.Fatalf("api: %+v %v", a, err)
	}
}
