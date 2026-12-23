package queue

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"net/url"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/vasistamagam/distributed-jobscheduler/internal/testdb"
)

// pgProxy is a TCP proxy to Postgres. With pooler set it behaves like a transaction-mode pooler (PgBouncer) as seen
// by a listener: the client is attached to the server connection only while a request is in flight (from the
// client's message until the server's ReadyForQuery), so a NotificationResponse ('A') is forwarded then and
// swallowed when the client is idle. LISTEN therefore succeeds, a notification caused by the client's OWN
// statement (a self-probe) still arrives, and a hint sent later by another client never does. That asymmetry is why
// the Listener's probe must come from a second connection: measured against a real PgBouncer, a probe sent through
// the listening connection reported a healthy listener that never received a real hint.
type pgProxy struct {
	ln net.Listener
}

func newPGProxy(t *testing.T, target string, pooler bool) *pgProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				s, err := net.Dial("tcp", target)
				if err != nil {
					return
				}
				defer s.Close()
				var inflight atomic.Bool // a client request has been sent and the server has not said ReadyForQuery
				go func() {              // client -> server: untouched, but any traffic means a request is now in flight
					buf := make([]byte, 32*1024)
					for {
						n, err := c.Read(buf)
						if n > 0 {
							inflight.Store(true)
							if _, werr := s.Write(buf[:n]); werr != nil {
								return
							}
						}
						if err != nil {
							return
						}
					}
				}()
				// server -> client: Postgres messages are a type byte, an int32 length (which includes itself) and a
				// payload. With sslmode=disable the stream is framed from the first byte.
				hdr := make([]byte, 5)
				for {
					if _, err := io.ReadFull(s, hdr); err != nil {
						return
					}
					body := make([]byte, binary.BigEndian.Uint32(hdr[1:])-4)
					if _, err := io.ReadFull(s, body); err != nil {
						return
					}
					if pooler && hdr[0] == 'A' && !inflight.Load() {
						continue // the client is detached from this server connection: the pooler has nowhere to send it
					}
					if hdr[0] == 'Z' {
						inflight.Store(false)
					}
					if _, err := c.Write(append(append([]byte{}, hdr...), body...)); err != nil {
						return
					}
				}
			}()
		}
	}()
	return &pgProxy{ln: ln}
}

// dsnVia returns a DSN for the same database and credentials that goes through the proxy.
func (p *pgProxy) dsnVia(t *testing.T, directDSN string) string {
	t.Helper()
	cfg, err := pgx.ParseConfig(directDSN)
	if err != nil {
		t.Fatal(err)
	}
	_, port, _ := net.SplitHostPort(p.ln.Addr().String())
	u := url.URL{Scheme: "postgres", User: url.UserPassword(cfg.User, cfg.Password),
		Host: net.JoinHostPort("127.0.0.1", port), Path: "/" + cfg.Database, RawQuery: "sslmode=disable"}
	return u.String()
}

func directTarget(t *testing.T, dsn string) string {
	t.Helper()
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	return net.JoinHostPort(cfg.Host, strconv.Itoa(int(cfg.Port)))
}

func runListener(t *testing.T, dsn string, probeTimeout time.Duration) *Listener {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	l := NewListener(dsn, []string{"default"}, quietTestLog(), nil)
	l.probeTimeout = probeTimeout
	done := make(chan struct{})
	go func() { l.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return l
}

func waitFor(t *testing.T, what string, within time.Duration, cond func() bool) bool {
	t.Helper()
	for deadline := time.Now().Add(within); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if cond() {
			return true
		}
	}
	return false
}

// Behind something that accepts LISTEN but never delivers (a transaction-mode pooler), the listener must NOT
// report healthy: a worker that believed it was listening would never wake and, with a raised fallback poll,
// would find work only at the fallback interval. Found by running against a real PgBouncer: before the probe,
// Healthy() was true while no hint ever arrived.
func TestListenerBehindANotificationSwallowingPoolerStaysUnhealthy(t *testing.T) {
	pool := testdb.New(t, 4)
	direct := pool.Config().ConnString()
	p := newPGProxy(t, directTarget(t, direct), true)
	l := runListener(t, p.dsnVia(t, direct), 300*time.Millisecond)

	if waitFor(t, "healthy", 2500*time.Millisecond, l.Healthy) {
		t.Fatal("Healthy() is true although the connection cannot deliver notifications: workers would trust it and not poll normally")
	}
}

// The control: the same proxy without swallowing becomes healthy and delivers hints. Without it, the test above
// could pass merely because the proxy is broken.
func TestListenerThroughATransparentProxyIsHealthyAndReceivesHints(t *testing.T) {
	pool := testdb.New(t, 4)
	direct := pool.Config().ConnString()
	p := newPGProxy(t, directTarget(t, direct), false)
	l := runListener(t, p.dsnVia(t, direct), 2*time.Second)

	if !waitFor(t, "healthy", 8*time.Second, l.Healthy) {
		t.Fatal("not healthy through a transparent proxy: the probe is broken")
	}
	<-l.Wake() // the catch-up signal
	n := NewNotifier(pool, 0, nil)
	defer n.Close()
	n.Notify("default")
	select {
	case <-l.Wake():
	case <-time.After(3 * time.Second):
		t.Fatal("a hint sent by another client was not delivered through the transparent proxy")
	}
}
