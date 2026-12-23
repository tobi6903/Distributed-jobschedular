package outbox_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/vasistamagam/distributed-jobscheduler/internal/outbox"
)

func post(t *testing.T, url, secret, id, headerID, body string, signAt time.Time) int {
	t.Helper()
	req, _ := http.NewRequest("POST", url, strings.NewReader(body))
	req.Header.Set("X-Webhook-Id", headerID)
	req.Header.Set("X-Webhook-Signature", outbox.Sign(secret, signAt, []byte(body)))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode
}

func TestSinkCountsDuplicatesAndBadDeliveries(t *testing.T) {
	sink := &outbox.Sink{Secret: "whsec_k"}
	srv := httptest.NewServer(sink.Handler())
	defer srv.Close()
	now := time.Now()
	ev := func(id string) string { return `{"id":"` + id + `","type":"job.succeeded"}` }

	post(t, srv.URL, "whsec_k", "a", "a", ev("a"), now)
	post(t, srv.URL, "whsec_k", "a", "a", ev("a"), now) // a duplicate (a redelivery)
	post(t, srv.URL, "whsec_k", "b", "b", ev("b"), now)
	post(t, srv.URL, "whsec_other", "c", "c", ev("c"), now)             // signed with the wrong secret
	post(t, srv.URL, "whsec_k", "d", "d", ev("d"), now.Add(-time.Hour)) // signature too old (a replay)
	post(t, srv.URL, "whsec_k", "e", "other-id", ev("e"), now)          // header disagrees with the body
	post(t, srv.URL, "whsec_k", "f", "f", "not json", now)

	st := sink.Stats()
	want := outbox.SinkStats{Received: 5, Distinct: 4, Duplicates: 1, BadSignatures: 2, Malformed: 2}
	if st != want {
		t.Fatalf("stats = %+v, want %+v", st, want)
	}
	resp, err := http.Get(srv.URL + "/ids")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	ids, _ := io.ReadAll(resp.Body)
	if string(ids) != "a\nb\nc\nd\n" {
		t.Fatalf("ids = %q", ids)
	}
}

func TestSinkInjectsFailures(t *testing.T) {
	sink := &outbox.Sink{FailRate: 1}
	srv := httptest.NewServer(sink.Handler())
	defer srv.Close()
	if code := post(t, srv.URL, "", "a", "a", `{"id":"a"}`, time.Now()); code != http.StatusServiceUnavailable {
		t.Fatalf("status %d, want 503", code)
	}
	if st := sink.Stats(); st.InjectedFailures != 1 || st.Received != 0 {
		t.Fatalf("stats = %+v", st)
	}
}

// With a Delay the sink answers late but records the event even if the sender gave up in the meantime: the sender
// sees a failure, the receiver has the event, and the retry is a duplicate. That is the at-least-once window.
func TestSinkDelayRecordsEventsTheSenderGaveUpOn(t *testing.T) {
	sink := &outbox.Sink{Delay: 150 * time.Millisecond}
	srv := httptest.NewServer(sink.Handler())
	defer srv.Close()
	impatient := &http.Client{Timeout: 20 * time.Millisecond}
	req, _ := http.NewRequest("POST", srv.URL, strings.NewReader(`{"id":"a"}`))
	req.Header.Set("X-Webhook-Id", "a")
	if resp, err := impatient.Do(req); err == nil {
		resp.Body.Close()
		t.Fatal("the impatient client should have timed out")
	}
	deadline := time.Now().Add(2 * time.Second)
	for sink.Stats().Received == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := sink.Stats(); got.Received != 1 || got.Distinct != 1 {
		t.Fatalf("stats = %+v, want the abandoned delivery recorded once", got)
	}
	// The relay's retry of the same event is then a duplicate.
	req2, _ := http.NewRequest("POST", srv.URL, strings.NewReader(`{"id":"a"}`))
	req2.Header.Set("X-Webhook-Id", "a")
	resp, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if got := sink.Stats(); got.Received != 2 || got.Distinct != 1 || got.Duplicates != 1 {
		t.Fatalf("stats = %+v, want 1 duplicate", got)
	}
}
