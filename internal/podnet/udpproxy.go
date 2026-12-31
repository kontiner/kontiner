package podnet

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// UDPProxy opens the NodePorts of the Services with protocol udp on this
// worker. UDP has no connections, so all packets from one client address and
// port are a session: they go to the same instance, and what that sends back
// goes to the client. Sessions start on the ready endpoints in turn.
//
// The kernel does not forward these ports, also where it forwards TCP: it
// remembers the instance for as long as the client keeps sending, so a client
// that never pauses would send to an instance that is gone. Here a session
// ends with its endpoint, and the client's next packet starts another.
type UDPProxy struct {
	// ListenHost is the address ports are opened on ("" = all).
	ListenHost string
	// Dial connects to an endpoint (default: with the ProxyMark packet mark).
	Dial func(addr string) (*net.UDPConn, error)
	Log  io.Writer
	// Idle ends a session without packets (default 2m), and Unanswered one
	// that the instance has never answered (default 30s), like the kernel.
	Idle, Unanswered time.Duration
	// MaxSessions bounds those of one port (default 4096).
	MaxSessions int

	mu    sync.Mutex
	ports map[int]*udpPort
}

type udpPort struct {
	proxy *UDPProxy
	conns []*net.UDPConn // one for IPv4 and one for IPv6

	mu        sync.Mutex
	name      string
	endpoints []string
	next      int
	sessions  map[udpClient]*udpSession
	closed    bool
	fullAt    time.Time // when it was last logged that there are too many
}

// udpClient is a client, and the address of this host it sent to: the answer
// must come from there.
type udpClient struct {
	from netip.AddrPort
	to   netip.Addr
}

type udpSession struct {
	endpoint string
	up       *net.UDPConn
	last     atomic.Int64 // when a packet last passed, in ns
	answered atomic.Bool
}

// maxDatagram is the largest UDP payload.
const maxDatagram = 65535

var datagrams = sync.Pool{New: func() any { b := make([]byte, maxDatagram); return &b }}

// Sync opens, updates, and closes ports to match nodePorts, and ends the
// sessions with endpoints that are gone. A port that cannot be opened is
// reported and retried on the next sync.
func (p *UDPProxy) Sync(nodePorts []NodePort) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ports == nil {
		p.ports = map[int]*udpPort{}
	}
	want := map[int]bool{}
	var errs []error
	for _, np := range nodePorts {
		want[np.Port] = true
		name := np.Box + "/" + np.Service
		u := p.ports[np.Port]
		if u == nil {
			conns, err := listenUDP(p.ListenHost, np.Port)
			if err != nil {
				errs = append(errs, fmt.Errorf("nodePort %d/udp (%s): %w", np.Port, name, err))
				continue
			}
			u = &udpPort{proxy: p, conns: conns, sessions: map[udpClient]*udpSession{}}
			p.ports[np.Port] = u
			p.logf("nodeport: %d/udp -> %s", np.Port, name)
			for _, c := range conns {
				go u.serve(c)
			}
		}
		u.set(name, np.Endpoints)
	}
	for port, u := range p.ports {
		if !want[port] {
			u.close()
			delete(p.ports, port)
			p.logf("nodeport: closed %d/udp", port)
		}
	}
	return errors.Join(errs...)
}

// Close closes every port and ends its sessions.
func (p *UDPProxy) Close() { _ = p.Sync(nil) }

func (p *UDPProxy) logf(format string, args ...any) {
	if p.Log != nil {
		fmt.Fprintf(p.Log, format+"\n", args...)
	}
}

func (u *udpPort) set(name string, endpoints []string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.name, u.endpoints = name, slices.Sorted(slices.Values(endpoints))
	for c, s := range u.sessions {
		if !slices.Contains(u.endpoints, s.endpoint) {
			u.endLocked(c, s)
		}
	}
}

func (u *udpPort) close() {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.closed = true
	for _, c := range u.conns {
		c.Close()
	}
	for c, s := range u.sessions {
		u.endLocked(c, s)
	}
}

func (u *udpPort) endLocked(c udpClient, s *udpSession) {
	s.up.Close()
	if u.sessions[c] == s {
		delete(u.sessions, c)
	}
}

func (u *udpPort) end(c udpClient, s *udpSession) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.endLocked(c, s)
}

// serve passes the packets of clients on, in the order they come.
func (u *udpPort) serve(conn *net.UDPConn) {
	buf, oob := make([]byte, maxDatagram), make([]byte, 128)
	for {
		n, on, _, from, err := conn.ReadMsgUDPAddrPort(buf, oob)
		if errors.Is(err, net.ErrClosed) {
			return
		}
		if err != nil {
			time.Sleep(10 * time.Millisecond) // such as no memory: do not spin
			continue
		}
		c := udpClient{from: from, to: packetDestination(oob[:on])}
		// An instance that refused the packet before this one ends its session
		// here: try the others.
		for range 3 {
			s := u.session(conn, c)
			if s == nil {
				break // no ready instance, or too many sessions
			}
			s.last.Store(time.Now().UnixNano())
			if _, err := s.up.Write(buf[:n]); err == nil || errors.Is(err, unix.EMSGSIZE) {
				break
			}
			u.end(c, s)
		}
	}
}

// session returns the client's session, and starts one if there is none.
func (u *udpPort) session(conn *net.UDPConn, c udpClient) *udpSession {
	u.mu.Lock()
	defer u.mu.Unlock()
	if s := u.sessions[c]; s != nil {
		return s
	}
	if u.closed || len(u.endpoints) == 0 {
		return nil
	}
	most := u.proxy.MaxSessions
	if most == 0 {
		most = 4096
	}
	if len(u.sessions) >= most {
		if time.Since(u.fullAt) > time.Minute {
			u.fullAt = time.Now()
			u.proxy.logf("nodeport: %s has %d UDP clients at once, the most possible: new ones are refused", u.name, most)
		}
		return nil
	}
	dial := u.proxy.Dial
	if dial == nil {
		dial = markedDialUDP
	}
	for range u.endpoints {
		ep := u.endpoints[u.next%len(u.endpoints)]
		u.next++
		up, err := dial(ep)
		if err != nil {
			continue
		}
		s := &udpSession{endpoint: ep, up: up}
		s.last.Store(time.Now().UnixNano())
		u.sessions[c] = s
		go u.answer(conn, c, s)
		return s
	}
	return nil
}

// answer passes what the instance sends to the client, until the session ends.
func (u *udpPort) answer(conn *net.UDPConn, c udpClient, s *udpSession) {
	defer u.end(c, s)
	raw, err := s.up.SyscallConn()
	if err != nil {
		return
	}
	idle, unanswered := u.proxy.Idle, u.proxy.Unanswered
	if idle == 0 {
		idle = 2 * time.Minute
	}
	if unanswered == 0 {
		unanswered = 30 * time.Second
	}
	source := packetSource(c.to)
	for {
		limit := unanswered
		if s.answered.Load() {
			limit = idle
		}
		until := time.Unix(0, s.last.Load()).Add(limit)
		if !time.Now().Before(until) || s.up.SetReadDeadline(until) != nil {
			return
		}
		// A session that waits holds no buffer.
		var buf *[]byte
		var n int
		var rerr error
		err := raw.Read(func(fd uintptr) bool {
			buf = datagrams.Get().(*[]byte)
			if n, rerr = unix.Read(int(fd), *buf); rerr == unix.EAGAIN || rerr == unix.EINTR {
				datagrams.Put(buf)
				buf = nil
				return false
			}
			return true
		})
		if errors.Is(err, os.ErrDeadlineExceeded) {
			continue // packets of the client may have extended it
		}
		if err == nil && rerr == nil {
			s.answered.Store(true)
			s.last.Store(time.Now().UnixNano())
			_, _, _ = conn.WriteMsgUDPAddrPort((*buf)[:n], source, c.from)
		}
		if buf != nil {
			datagrams.Put(buf)
		}
		if err != nil || rerr != nil {
			return // closed, or nothing listens there
		}
	}
}

// listenUDP opens port for IPv4 and, if the host has it, IPv6. The sockets
// tell to which address of the host a packet came.
func listenUDP(host string, port int) ([]*net.UDPConn, error) {
	var conns []*net.UDPConn
	for _, v := range []struct {
		network       string
		level, option int
	}{{"udp4", unix.IPPROTO_IP, unix.IP_PKTINFO}, {"udp6", unix.IPPROTO_IPV6, unix.IPV6_RECVPKTINFO}} {
		if a, err := netip.ParseAddr(host); err == nil && a.Is4() != (v.network == "udp4") {
			continue
		}
		lc := net.ListenConfig{Control: controlSocket(func(fd int) error { return unix.SetsockoptInt(fd, v.level, v.option, 1) })}
		c, err := lc.ListenPacket(context.Background(), v.network, net.JoinHostPort(host, strconv.Itoa(port)))
		if err != nil {
			if len(conns) > 0 && !errors.Is(err, unix.EADDRINUSE) {
				break // a host without IPv6
			}
			for _, c := range conns {
				c.Close()
			}
			return nil, err
		}
		u := c.(*net.UDPConn)
		_ = u.SetReadBuffer(4 << 20) // for bursts; the host may allow less
		conns = append(conns, u)
	}
	return conns, nil
}

func controlSocket(f func(fd int) error) func(string, string, syscall.RawConn) error {
	return func(_, _ string, rc syscall.RawConn) error {
		var serr error
		if err := rc.Control(func(fd uintptr) { serr = f(int(fd)) }); err != nil {
			return err
		}
		return serr
	}
}

func markedDialUDP(addr string) (*net.UDPConn, error) {
	d := net.Dialer{Control: markSocket}
	c, err := d.Dial("udp4", addr)
	if err != nil {
		return nil, err
	}
	return c.(*net.UDPConn), nil
}

// packetDestination is the address of this host in a packet's control
// messages, or an invalid one.
func packetDestination(oob []byte) netip.Addr {
	msgs, err := unix.ParseSocketControlMessage(oob)
	if err != nil {
		return netip.Addr{}
	}
	for _, m := range msgs {
		switch {
		case m.Header.Level == unix.IPPROTO_IP && m.Header.Type == unix.IP_PKTINFO && len(m.Data) >= unix.SizeofInet4Pktinfo:
			// ifindex, the local address, and the packet's destination, which
			// differ for a broadcast.
			return netip.AddrFrom4([4]byte(m.Data[4:8]))
		case m.Header.Level == unix.IPPROTO_IPV6 && m.Header.Type == unix.IPV6_PKTINFO && len(m.Data) >= unix.SizeofInet6Pktinfo:
			a := netip.AddrFrom16([16]byte(m.Data[:16]))
			if a.IsLinkLocalUnicast() {
				a = a.WithZone(strconv.Itoa(int(binary.NativeEndian.Uint32(m.Data[16:20]))))
			}
			return a
		}
	}
	return netip.Addr{}
}

// packetSource is the control message that sends a packet from a.
func packetSource(a netip.Addr) []byte {
	switch {
	case a.Is4():
		return unix.PktInfo4(&unix.Inet4Pktinfo{Spec_dst: a.As4()})
	case a.Is6():
		info := unix.Inet6Pktinfo{Addr: a.As16()}
		if i, err := strconv.ParseUint(a.Zone(), 10, 32); err == nil {
			info.Ifindex = uint32(i)
		}
		return unix.PktInfo6(&info)
	}
	return nil
}
