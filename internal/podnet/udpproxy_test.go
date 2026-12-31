package podnet

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"testing"
	"time"
)

// udpEcho answers every packet with its name, the sender, and the packet.
func udpEcho(t *testing.T, name string) *net.UDPConn {
	t.Helper()
	c, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	go func() {
		buf := make([]byte, maxDatagram)
		for {
			n, from, err := c.ReadFromUDPAddrPort(buf)
			if err != nil {
				return
			}
			if n > 1000 { // a large one comes back as it is
				_, _ = c.WriteToUDPAddrPort(buf[:n], from)
				continue
			}
			_, _ = c.WriteToUDPAddrPort([]byte(name+":"+string(buf[:n])), from)
		}
	}()
	return c
}

func udpClientTo(t *testing.T, network, addr string) *net.UDPConn {
	t.Helper()
	c, err := net.Dial(network, addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c.(*net.UDPConn)
}

// ask sends msg and returns the answer, "" if there is none.
func ask(t *testing.T, c *net.UDPConn, msg string) string {
	t.Helper()
	if _, err := c.Write([]byte(msg)); err != nil {
		return ""
	}
	_ = c.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	buf := make([]byte, maxDatagram)
	n, err := c.Read(buf)
	if err != nil {
		return ""
	}
	return string(buf[:n])
}

func udpProxy(t *testing.T, host string) *UDPProxy {
	t.Helper()
	p := &UDPProxy{ListenHost: host, Dial: func(addr string) (*net.UDPConn, error) {
		c, err := net.Dial("udp4", addr)
		if err != nil {
			return nil, err
		}
		return c.(*net.UDPConn), nil
	}}
	t.Cleanup(p.Close)
	return p
}

func (p *UDPProxy) sessions(port int) int {
	p.mu.Lock()
	u := p.ports[port]
	p.mu.Unlock()
	u.mu.Lock()
	defer u.mu.Unlock()
	return len(u.sessions)
}

func udpPortOf(t *testing.T) int {
	t.Helper()
	c, err := net.ListenPacket("udp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	return c.LocalAddr().(*net.UDPAddr).Port
}

func TestUDPProxy(t *testing.T) {
	a, b := udpEcho(t, "a"), udpEcho(t, "b")
	p, port := udpProxy(t, "127.0.0.1"), udpPortOf(t)
	sync := func(eps ...*net.UDPConn) {
		t.Helper()
		np := NodePort{Port: port, Box: "dns", Service: "dns"}
		for _, e := range eps {
			np.Endpoints = append(np.Endpoints, e.LocalAddr().String())
		}
		if err := p.Sync([]NodePort{np}); err != nil {
			t.Fatal(err)
		}
	}
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	sync(a, b)
	seen := map[string]int{}
	var clients []*net.UDPConn
	for i := range 4 {
		c := udpClientTo(t, "udp4", addr)
		clients = append(clients, c)
		first := ask(t, c, fmt.Sprint(i))
		who, msg, _ := strings.Cut(first, ":")
		if msg != fmt.Sprint(i) {
			t.Fatalf("client %d got %q", i, first)
		}
		seen[who]++
		// The same client stays with its instance.
		for range 3 {
			if got := ask(t, c, "again"); got != who+":again" {
				t.Errorf("client %d of %s got %q", i, who, got)
			}
		}
	}
	if seen["a"] != 2 || seen["b"] != 2 {
		t.Errorf("not in turn: %v", seen)
	}
	// The largest datagram passes both ways.
	big := bytes.Repeat([]byte("x"), 65507)
	if got := ask(t, clients[0], string(big)); got != string(big) {
		t.Errorf("a datagram of %d bytes came back with %d", len(big), len(got))
	}
	// An endpoint that is gone takes no client with it.
	sync(b)
	for i, c := range clients {
		if got := ask(t, c, "moved"); got != "b:moved" {
			t.Errorf("client %d after a left: %q", i, got)
		}
	}
	// One that refuses packets before the plan says so: the client's next
	// packets reach the other.
	sync(a, b)
	b.Close()
	_ = ask(t, clients[0], "lost")
	got := ""
	for range 3 {
		if got = ask(t, clients[0], "next"); got != "" {
			break
		}
	}
	if got != "a:next" {
		t.Errorf("after b died: %q", got)
	}
	sync()
	if got := ask(t, clients[0], "nobody"); got != "" {
		t.Errorf("answered without an endpoint: %q", got)
	}
	_ = p.Sync(nil)
	c, err := net.ListenPacket("udp4", addr)
	if err != nil {
		t.Fatalf("the port is still open: %v", err)
	}
	c.Close()
}

func TestUDPSessionsEnd(t *testing.T) {
	a := udpEcho(t, "a")
	mute, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer mute.Close()
	p := udpProxy(t, "127.0.0.1")
	p.Idle, p.Unanswered, p.MaxSessions = 600*time.Millisecond, 200*time.Millisecond, 2
	ports := []int{udpPortOf(t), udpPortOf(t)}
	if err := p.Sync([]NodePort{{Port: ports[0], Endpoints: []string{a.LocalAddr().String()}},
		{Port: ports[1], Endpoints: []string{mute.LocalAddr().String()}}}); err != nil {
		t.Fatal(err)
	}
	to := func(port int) *net.UDPConn {
		return udpClientTo(t, "udp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
	}
	one, two, three := to(ports[0]), to(ports[0]), to(ports[0])
	if ask(t, one, "x") != "a:x" || ask(t, two, "x") != "a:x" {
		t.Fatal("no answer")
	}
	if got := ask(t, three, "x"); got != "" {
		t.Errorf("a third session: %q", got)
	}
	_, _ = to(ports[1]).Write([]byte("x"))
	wait := func(port, want int, within time.Duration) {
		t.Helper()
		for end := time.Now().Add(within); p.sessions(port) != want; time.Sleep(10 * time.Millisecond) {
			if time.Now().After(end) {
				t.Fatalf("%d sessions, want %d", p.sessions(port), want)
			}
		}
	}
	wait(ports[1], 1, time.Second)
	wait(ports[1], 0, 2*time.Second)
	wait(ports[0], 0, 3*time.Second)
	if got := ask(t, three, "x"); got != "a:x" {
		t.Errorf("after the others ended: %q", got)
	}
}

// The answer comes from the address that the client sent to. A connected
// client drops it otherwise.
func TestUDPAnswersFromTheAddressAsked(t *testing.T) {
	a := udpEcho(t, "a")
	p, port := udpProxy(t, ""), udpPortOf(t)
	if err := p.Sync([]NodePort{{Port: port, Endpoints: []string{a.LocalAddr().String()}}}); err != nil {
		t.Fatal(err)
	}
	for _, x := range []struct{ network, host string }{{"udp4", "127.0.0.1"}, {"udp4", "127.0.0.2"}, {"udp6", "::1"}} {
		if x.network == "udp6" {
			if c, err := net.ListenPacket("udp6", "[::1]:0"); err != nil {
				t.Log("no IPv6 here")
				continue
			} else {
				c.Close()
			}
		}
		if got := ask(t, udpClientTo(t, x.network, net.JoinHostPort(x.host, strconv.Itoa(port))), "x"); got != "a:x" {
			t.Errorf("%s: %q", x.host, got)
		}
	}
}

// An instance that is detached leaves the UDP ports at once, too.
func TestUDPInPlan(t *testing.T) {
	ctx := context.Background()
	n, r := kernelNetwork(t, NodePortKernel)
	n.udp.ListenHost = "127.0.0.1"
	p := plan()
	if err := n.Apply(ctx, p); err != nil {
		t.Fatal(err)
	}
	a, err := n.Attach("web-web-1", "web", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	local, port := a.IP.Addr().String(), freeNodePort(t)
	p.UDPNodePorts = []NodePort{{Port: port, Box: "web", Service: "web", Endpoints: []string{local + ":53", "10.88.2.9:53"}}}
	p.SharedUDP = []SharedService{{Box: "web", Service: "dns", Port: 5353, Clients: []string{AllBoxes}, Addresses: []string{local}, Ready: []string{local}}}
	if err := n.Apply(ctx, p); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(r.lastForward(), "10.88.2.9") {
		t.Error("the kernel forwards a UDP port")
	}
	_, _, shared, _ := n.effectiveViewLocked()
	rules := Ruleset(Firewall{ClusterCIDR: p.ClusterCIDR, Subnet: p.Subnet, Shared: shared})
	if !strings.Contains(rules, "udp dport @shared_open_udp accept") || strings.Contains(rules, "tcp dport @shared") {
		t.Errorf("shared over UDP:\n%s", rules)
	}
	if err := n.Detach(ctx, "web-web-1"); err != nil {
		t.Fatal(err)
	}
	if eps := n.udp.ports[port].endpoints; len(eps) != 1 || eps[0] != "10.88.2.9:53" {
		t.Errorf("endpoints after the detach: %v", eps)
	}
	bad := plan()
	bad.UDPNodePorts = []NodePort{{Port: 30000, Endpoints: []string{netip.MustParseAddr("192.0.2.1").String() + ":53"}}}
	if bad.Validate() == nil {
		t.Error("an endpoint outside the cluster is accepted")
	}
}
