package image

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"strings"
	"syscall"
	"time"
)

// TenantRules say where a node connects to for the images of tenants. The node
// is inside the networks that the firewall keeps from their instances, and a
// tenant sees why a pull failed, so the same limits hold for pulls.
type TenantRules struct {
	// Hosts returns the registries that may have any address: HOST for port
	// 443, or HOST:PORT. Nil: none.
	Hosts func() ([]string, error)
	// Platform reports whether an address is one of the cluster itself. Only
	// port 443 is open there.
	Platform func(netip.Addr) bool
}

var errTenantAddress = errors.New("address not open to tenants")

// notInternet are the ranges among the global addresses that lead elsewhere:
// the ones of the firewall (podnet), and IPv6 that holds an IPv4 address.
var notInternet = func() (list []netip.Prefix) {
	for _, s := range []string{
		"0.0.0.0/8", "100.64.0.0/10", "192.0.0.0/24", "198.18.0.0/15", "240.0.0.0/4",
		"2001::/23", "2002::/16",
	} {
		list = append(list, netip.MustParsePrefix(s))
	}
	return list
}()

var globalIPv6 = netip.MustParsePrefix("2000::/3")

func onInternet(a netip.Addr) bool {
	if !a.IsGlobalUnicast() || a.IsPrivate() || a.Is6() && !globalIPv6.Contains(a) {
		return false
	}
	return !slices.ContainsFunc(notInternet, func(p netip.Prefix) bool { return p.Contains(a) })
}

// check is called with each address just before the connection to it, after the
// name was looked up. So neither a name nor a redirect gets around it.
func (t TenantRules) check(address string) error {
	ap, err := netip.ParseAddrPort(address)
	if err != nil {
		return errTenantAddress
	}
	a := ap.Addr().Unmap()
	if !onInternet(a) || ap.Port() != 443 && t.Platform != nil && t.Platform(a) {
		return errTenantAddress
	}
	return nil
}

// open reports whether an operator opened a registry, HOST:PORT.
func (t TenantRules) open(address string) (bool, error) {
	if t.Hosts == nil {
		return false, nil
	}
	hosts, err := t.Hosts()
	if err != nil {
		return false, err
	}
	return slices.ContainsFunc(hosts, func(h string) bool {
		if _, _, err := net.SplitHostPort(h); err != nil {
			h = net.JoinHostPort(strings.Trim(h, "[]"), "443")
		}
		return strings.EqualFold(h, address)
	}), nil
}

// Transport returns a copy of base that keeps to the rules. It shares no
// connections with base. A proxy that base uses is reached under the same
// rules, and decides itself where it connects to.
func (t TenantRules) Transport(base *http.Transport) *http.Transport {
	tr := base.Clone()
	plain := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}
	limited := *plain
	limited.Control = func(_, address string, _ syscall.RawConn) error { return t.check(address) }
	tr.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		open, err := t.open(address)
		if err != nil {
			return nil, err
		}
		if open {
			return plain.DialContext(ctx, network, address)
		}
		c, err := limited.DialContext(ctx, network, address)
		if errors.Is(err, errTenantAddress) {
			// Without the address that the name has here.
			return nil, fmt.Errorf("%s is not on the public internet, or belongs to the cluster: images of tenants come from there only if an operator allows it", address)
		}
		return c, err
	}
	return tr
}

// noTransport refuses every request.
type noTransport struct{}

func (noTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errors.New("this worker cannot pull images of tenants")
}
