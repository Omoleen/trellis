package httpclient

import (
	"fmt"
	"net"
	"net/netip"
	"syscall"
	"time"
)

var cgnat = netip.MustParsePrefix("100.64.0.0/10")

// SafeDialer refuses connections to non-public addresses. The check runs on
// the resolved IP at connect time, so DNS rebinding cannot get around it.
func SafeDialer() *net.Dialer {
	return &net.Dialer{
		Timeout: 5 * time.Second,
		Control: func(_, address string, _ syscall.RawConn) error {
			host, _, err := net.SplitHostPort(address)
			if err != nil {
				return err
			}
			ip, err := netip.ParseAddr(host)
			if err != nil {
				return err
			}
			if !public(ip.Unmap()) {
				return fmt.Errorf("httpclient: refusing non-public address %s", ip)
			}
			return nil
		},
	}
}

func public(ip netip.Addr) bool {
	return ip.IsGlobalUnicast() && !ip.IsPrivate() && !cgnat.Contains(ip)
}
