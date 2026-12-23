package outbox

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"time"
)

func signWith(secret, ts string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(ts))
	mac.Write([]byte("."))
	mac.Write(body)
	return "t=" + ts + ",v1=" + hex.EncodeToString(mac.Sum(nil))
}

// Verify checks an X-Webhook-Signature header against the body. It is the reference implementation for receivers
// (and what the tests use): constant-time comparison, and a tolerance window on the timestamp so a captured
// request cannot be replayed later.
func Verify(secret, header string, body []byte, now time.Time, tolerance time.Duration) error {
	ts, sig, ok := strings.Cut(header, ",")
	tsv, hasT := strings.CutPrefix(ts, "t=")
	v1, hasV := strings.CutPrefix(sig, "v1=")
	if !ok || !hasT || !hasV {
		return errors.New("malformed signature header")
	}
	unix, err := strconv.ParseInt(tsv, 10, 64)
	if err != nil {
		return errors.New("malformed signature timestamp")
	}
	if d := now.Sub(time.Unix(unix, 0)); d > tolerance || d < -tolerance {
		return errors.New("signature timestamp outside the tolerance window")
	}
	want := signWith(secret, tsv, body)
	_, wantSig, _ := strings.Cut(want, ",v1=")
	if !hmac.Equal([]byte(wantSig), []byte(v1)) {
		return errors.New("signature mismatch")
	}
	return nil
}
