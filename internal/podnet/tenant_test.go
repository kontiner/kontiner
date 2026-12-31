package podnet

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestTenantFirewall(t *testing.T) {
	f := Firewall{Subnet: "10.1.1.0/24", ClusterCIDR: "10.1.0.0/16", Boxes: map[string][]string{"ktn-red--web": {"10.1.1.2"}, "shop": {"10.1.1.3"}}}
	sh := SharedService{Box: "shop", Clients: []string{AllBoxes}, Addresses: []string{"10.1.1.3"}, Port: 80}
	f.Shared = []SharedService{sh}
	if sh.Allows("ktn-red--web") {
		t.Fatal("wildcard crossed tenants")
	}
	rules := Ruleset(f)
	for _, want := range []string{"10.1.1.1 udp dport 53 accept", "tcp dport 25 drop", "169.254.0.0/16", "ip daddr @peers drop"} {
		if !strings.Contains(rules, want) {
			t.Fatal(want)
		}
	}
	if strings.Contains(rules, "shared_open") || strings.Contains(rules, "%!") {
		t.Fatal(rules)
	}
}

// What a tenant's instance reaches on its worker and outside, with the real
// rules. An instance has no IPv6 address but the link-local one that the
// kernel gives it.
func TestLiveTenantEgress(t *testing.T) {
	if !liveNamespace(t) {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	host, outside := spawnNetNS(t), spawnNetNS(t)
	mustRunInNS(t, host, "sysctl", "-q", "-w", "net.ipv4.ip_forward=1")
	mustRunInNS(t, host, "ip", "link", "add", "up0", "type", "veth", "peer", "name", "out0")
	mustRunInNS(t, host, "ip", "link", "set", "out0", "netns", strconv.Itoa(outside))
	mustRunInNS(t, host, "ip", "addr", "add", "203.0.113.1/24", "dev", "up0")
	mustRunInNS(t, host, "ip", "link", "set", "up0", "up")
	for _, ip := range []string{"203.0.113.10/24", "203.0.113.20/24", "203.0.113.30/24", "203.0.113.31/24", "192.168.7.30/24"} {
		mustRunInNS(t, outside, "ip", "addr", "add", ip, "dev", "out0")
	}
	mustRunInNS(t, outside, "ip", "link", "set", "out0", "up")
	n, err := New(ctx, Options{Dir: t.TempDir(), HookBinary: "/bin/true", Runner: nsRunner{pid: host},
		ListenDNS: func(string) (net.PacketConn, error) { return net.ListenPacket("udp4", "127.0.0.1:0") }})
	if err != nil {
		t.Fatal(err)
	}
	mustRunInNS(t, host, "ip", "route", "add", "192.168.7.0/24", "dev", "up0")
	plan := Plan{ClusterCIDR: "10.88.0.0/16", Subnet: "10.88.1.0/24", Platform: []string{"203.0.113.10", "203.0.113.8/30"},
		Boxes: map[string][]string{"ktn-red--web": {"10.88.1.21"}, "plain": {"10.88.1.22"}},
		// Two workers with a public address and one with a private one; the
		// HTTPS entrance runs on this worker and on two of them.
		Peers: []Peer{{Node: "b", Address: "203.0.113.30", Subnet: "10.88.2.0/24", Entrance: true}, {Node: "c", Address: "203.0.113.31", Subnet: "10.88.3.0/24"},
			{Node: "d", Address: "192.168.7.30", Subnet: "10.88.4.0/24", Entrance: true}}}
	if err := n.Apply(ctx, plan); err != nil {
		t.Fatal(err)
	}
	plug := func(ip int) int {
		pid := spawnNetNS(t)
		port := fmt.Sprintf("port%d", ip)
		mustRunInNS(t, host, "ip", "link", "add", port, "type", "veth", "peer", "name", "peer0", "netns", strconv.Itoa(pid))
		mustRunInNS(t, host, "ip", "link", "set", port, "master", Bridge, "up")
		mustRunInNS(t, pid, "ip", "addr", "add", fmt.Sprintf("10.88.1.%d/24", ip), "dev", "peer0")
		mustRunInNS(t, pid, "ip", "link", "set", "peer0", "up")
		mustRunInNS(t, pid, "ip", "route", "add", "default", "via", "10.88.1.1")
		return pid
	}
	red, plain := plug(21), plug(22)
	for _, port := range []int{25, 443, 9433} {
		startServer(t, outside, port, "outside")
	}
	startServer(t, host, 9100, "host")
	startServer(t, host, 443, "host")
	if tryConnect(red, "203.0.113.1", 443, 0, "") == nil {
		t.Error("a tenant reaches port 443 of its worker, which has no entrance")
	}
	// The agent's own listener for the port would open on the host of this
	// test, so only the firewall gets this part of the plan.
	n.mu.Lock()
	n.plan.HostPorts = []NodePort{{Port: EntrancePort}}
	err = n.syncFirewallLocked(ctx)
	n.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		what string
		pid  int
		ip   string
		port int
		ok   bool
	}{
		{"tenant to the platform, 443", red, "203.0.113.10", 443, true},
		{"tenant to the platform, 9433", red, "203.0.113.10", 9433, false},
		{"tenant to others, 9433", red, "203.0.113.20", 9433, true},
		{"tenant to others, 25", red, "203.0.113.20", 25, false},
		{"tenant to its worker", red, "203.0.113.1", 9100, false},
		{"tenant to the entrance on its worker", red, "203.0.113.1", 443, true},
		{"tenant to the entrance on another worker", red, "203.0.113.30", 443, true},
		{"tenant to another port there", red, "203.0.113.30", 9433, false},
		{"tenant to an entrance with a private address", red, "192.168.7.30", 443, true},
		{"tenant to another port there", red, "192.168.7.30", 9433, false},
		{"tenant to a worker without entrance", red, "203.0.113.31", 443, false},
		{"no tenant to the platform, 9433", plain, "203.0.113.10", 9433, true},
		{"no tenant to its worker", plain, "203.0.113.1", 9100, true},
	} {
		if err := tryConnect(c.pid, c.ip, c.port, 0, ""); (err == nil) != c.ok {
			t.Errorf("%s: %v", c.what, err)
		}
	}
	if runInNS(red, "ping", "-c1", "-W1", "203.0.113.10") == nil {
		t.Error("a tenant pings the platform")
	}

	// The worker's link-local address on the bridge, which has none without
	// IPv6 in the kernel.
	var ll string
	for range 50 {
		out, err := nsRunner{pid: host}.Run(ctx, "", "ip", "-6", "-o", "addr", "show", "dev", Bridge, "scope", "link", "-tentative")
		if f := strings.Fields(string(out)); err == nil && len(f) > 3 {
			ll, _, _ = strings.Cut(f[3], "/")
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if ll == "" {
		t.Skip("no IPv6 on this kernel")
	}
	ping6 := func() error { return runInNS(red, "ping", "-6", "-c1", "-W1", ll+"%peer0") }
	if ping6() == nil {
		t.Error("a tenant reaches its worker over IPv6")
	}
	// The same without the rules, so that the check above means something.
	mustRunInNS(t, host, "nft", "delete", "table", "inet", "kontiner")
	for i := 0; ; i++ {
		if err := ping6(); err == nil {
			break
		} else if i == 10 {
			t.Fatalf("the test cannot reach the worker over IPv6 at all: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func TestPlatformAddress(t *testing.T) {
	n := &Network{plan: Plan{Peers: []Peer{{Address: "203.0.113.5"}}, Platform: []string{"203.0.113.20", "198.51.100.0/28"}}}
	for a, want := range map[string]bool{"203.0.113.5": true, "203.0.113.20": true, "198.51.100.15": true, "198.51.100.16": false, "203.0.113.6": false} {
		if n.PlatformAddress(netip.MustParseAddr(a)) != want {
			t.Errorf("%s: want %v", a, want)
		}
	}
}
