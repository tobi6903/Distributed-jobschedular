package outbox

import (
	"encoding/json"
	"io"
	"math/rand/v2"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
)

// Sink is a webhook receiver for demos, smoke tests and chaos runs (`jobctl webhook-sink`). It verifies every
// signature, deduplicates by event id and keeps exact counts, so a run can assert "every event arrived, and these
// many arrived more than once". It is a reference for what a real receiver must do, not a production service: it
// keeps everything in memory.
//
//	POST any path   accept an event (verifies X-Webhook-Signature when Secret is set)
//	GET  /stats     {"received", "distinct", "duplicates", "bad_signatures", "malformed", "injected_failures"}
//	GET  /ids       the distinct event ids, one per line, sorted
type Sink struct {
	Secret    string        // empty: signatures are not checked (and none is counted bad)
	Tolerance time.Duration // timestamp window for signatures (default 5 minutes)
	FailRate  float64       // answer 503 to this fraction of deliveries, to exercise the relay's retries
	// Delay holds every accepted delivery this long before answering, and records it regardless of whether the sender is
	// still there: a relay killed during the wait never sees the answer, so the event is delivered again (the at-least-once
	// window made visible, and a wide target for a chaos run's SIGKILL).
	Delay time.Duration

	mu    sync.Mutex
	seen  map[string]int
	stats SinkStats
}

// SinkStats are the counts a Sink keeps.
type SinkStats struct {
	Received         int `json:"received"`          // deliveries accepted (2xx), duplicates included
	Distinct         int `json:"distinct"`          // distinct event ids
	Duplicates       int `json:"duplicates"`        // Received - Distinct
	BadSignatures    int `json:"bad_signatures"`    // accepted deliveries whose signature did not verify
	Malformed        int `json:"malformed"`         // body not JSON, or its id disagrees with X-Webhook-Id
	InjectedFailures int `json:"injected_failures"` // deliveries answered 503 on purpose (FailRate)
}

// Handler returns the sink's HTTP handler.
func (s *Sink) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /stats", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(s.Stats())
	})
	mux.HandleFunc("GET /ids", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, strings.Join(s.IDs(), "\n")+"\n")
	})
	mux.HandleFunc("POST /", s.receive)
	return mux
}

// Stats returns a snapshot of the counts.
func (s *Sink) Stats() SinkStats {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.stats
	st.Distinct = len(s.seen)
	st.Duplicates = st.Received - st.Distinct
	return st
}

// IDs returns the distinct event ids received, sorted.
func (s *Sink) IDs() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := make([]string, 0, len(s.seen))
	for id := range s.seen {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

func (s *Sink) receive(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		http.Error(w, "read error", http.StatusBadRequest)
		return
	}
	if s.Delay > 0 {
		time.Sleep(s.Delay) // before taking the lock: deliveries wait in parallel, as a slow real receiver's would
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.FailRate > 0 && rand.Float64() < s.FailRate {
		s.stats.InjectedFailures++
		http.Error(w, "injected failure", http.StatusServiceUnavailable)
		return
	}
	if s.Secret != "" {
		tol := s.Tolerance
		if tol <= 0 {
			tol = 5 * time.Minute
		}
		if Verify(s.Secret, r.Header.Get("X-Webhook-Signature"), body, time.Now(), tol) != nil {
			s.stats.BadSignatures++
		}
	}
	var ev struct {
		ID string `json:"id"`
	}
	if json.Unmarshal(body, &ev) != nil || ev.ID == "" || ev.ID != r.Header.Get("X-Webhook-Id") {
		s.stats.Malformed++
		return
	}
	if s.seen == nil {
		s.seen = map[string]int{}
	}
	s.seen[ev.ID]++
	s.stats.Received++
}
