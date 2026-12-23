package outbox

import "testing"

// checkAddr is the SSRF guard: it sees the IP the dialer is about to connect to, after DNS.
func TestCheckAddr(t *testing.T) {
	for _, tc := range []struct {
		addr    string
		allowed bool
	}{
		{"93.184.216.34:443", true},
		{"[2606:2800:220:1:248:1893:25c8:1946]:443", true},
		{"8.8.8.8:80", true},
		{"100.63.255.255:443", true}, // just below the carrier-grade NAT range

		{"127.0.0.1:80", false},
		{"127.255.255.254:80", false},
		{"[::1]:80", false},
		{"10.0.0.5:443", false},
		{"172.16.0.1:443", false},
		{"172.31.255.255:443", false},
		{"192.168.1.1:443", false},
		{"169.254.169.254:80", false}, // cloud metadata
		{"[fe80::1]:80", false},
		{"[fd00::1]:443", false},         // unique local
		{"[::ffff:10.0.0.1]:443", false}, // IPv4-mapped private
		{"[::ffff:127.0.0.1]:443", false},
		{"0.0.0.0:80", false},
		{"0.1.2.3:80", false},
		{"100.64.0.1:443", false}, // carrier-grade NAT
		{"100.127.255.255:443", false},
		{"224.0.0.1:80", false}, // multicast
		{"[ff02::1]:80", false},

		{"example.com:443", false}, // the dialer passes IPs only; a name here means something is wrong: refuse
		{"no-port", false},
	} {
		err := checkAddr(tc.addr)
		if (err == nil) != tc.allowed {
			t.Errorf("checkAddr(%q) = %v, want allowed=%v", tc.addr, err, tc.allowed)
		}
	}
}

func TestTruncate(t *testing.T) {
	if got := truncate("short", 10); got != "short" {
		t.Errorf("truncate short = %q", got)
	}
	long := "é" + string(make([]byte, 600)) // multi-byte rune first: a byte cut must not leave invalid UTF-8
	got := truncate(long, 1)
	for _, r := range got {
		if r == '�' {
			t.Errorf("truncate produced invalid UTF-8: %q", got)
		}
	}
}
