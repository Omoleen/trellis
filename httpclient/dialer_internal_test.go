package httpclient

import (
	"net/netip"
	"testing"
)

// White-box (T15): public decides which resolved addresses may be dialled.

func TestPublicAddresses(t *testing.T) {
	t.Parallel()
	for addr, want := range map[string]bool{
		"8.8.8.8":         true,
		"2606:4700::1111": true,
		"127.0.0.1":       false, // loopback
		"::1":             false,
		"10.1.2.3":        false, // private
		"172.16.0.1":      false,
		"192.168.1.1":     false,
		"fd00::1":         false, // unique local
		"169.254.169.254": false, // cloud metadata (link-local)
		"fe80::1":         false,
		"100.64.0.1":      false, // carrier-grade NAT
		"100.127.255.254": false,
		"100.128.0.1":     true, // just outside it
		"0.0.0.0":         false,
		"224.0.0.1":       false, // multicast
	} {
		if got := public(netip.MustParseAddr(addr).Unmap()); got != want {
			t.Errorf("public(%s) = %v, want %v", addr, got, want)
		}
	}
	if public(netip.MustParseAddr("::ffff:127.0.0.1").Unmap()) {
		t.Error("an IPv4-mapped loopback address passed")
	}
}
