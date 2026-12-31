package master

import (
	"cmp"
	"context"
	"encoding/json"
	"io"
	"net"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/savana-id/kontiner/internal/store"
)

// Only the master that leads answers the API. The others pass connections
// through to it, unread: TLS stays between the client and the leader, whose
// certificate therefore names all masters. So it does not matter which master
// a worker or kt reaches, and all that meets in the memory of the leader
// (changes, logs, exec, volume moves) works across them.

// Address is where one of several masters is reached.
type Address struct {
	Name   string   `json:"name"`
	API    string   `json:"api"`              // host:port
	Public string   `json:"public,omitempty"` // host:port of the public listener
	Hosts  []string `json:"hosts,omitempty"`  // all names of its API
}

func loopbackHost(h string) bool {
	ip := net.ParseIP(h)
	return h == "localhost" || ip != nil && ip.IsLoopback()
}

// NewAddress picks what others use of the names that a master advertises: an
// IP address if there is one, because a DNS name may stand for all masters.
// API is empty when only this host can reach it.
func NewAddress(name string, advertise []string, listen string, publicIP net.IP, publicListen string) Address {
	a := Address{Name: name}
	for _, h := range advertise {
		if !loopbackHost(h) {
			a.Hosts = append(a.Hosts, h)
		}
	}
	if host, port, err := net.SplitHostPort(listen); err == nil && !loopbackHost(host) && len(a.Hosts) > 0 {
		h := a.Hosts[0]
		if i := slices.IndexFunc(a.Hosts, func(h string) bool { return net.ParseIP(h) != nil }); i >= 0 {
			h = a.Hosts[i]
		}
		a.API = net.JoinHostPort(h, port)
	}
	if _, port, err := net.SplitHostPort(publicListen); err == nil && publicIP != nil {
		a.Public = net.JoinHostPort(publicIP.String(), port)
	}
	return a
}

// Announce tells the other masters the address of this one, if there can be
// others.
func (m *Master) Announce(a Address) error {
	kv, ok := m.KV.(*store.EtcdKV)
	if !ok || !kv.Shared() || a.API == "" {
		return nil
	}
	raw, err := json.Marshal(a)
	if err != nil {
		return err
	}
	return kv.Announce(a.Name, raw)
}

// Addresses lists the masters that share the etcd kv, by name. It is empty
// for a master that is alone.
func Addresses(ctx context.Context, kv *store.EtcdKV) ([]Address, error) {
	raw, err := kv.Announced(ctx)
	if err != nil {
		return nil, err
	}
	var out []Address
	for name, v := range raw {
		var a Address
		if json.Unmarshal(v, &a) == nil && a.API != "" {
			a.Name = name
			out = append(out, a)
		}
	}
	slices.SortFunc(out, func(a, b Address) int { return cmp.Compare(a.Name, b.Name) })
	return out, nil
}

// WatchAddresses calls changed with the masters now and whenever they change,
// until ctx ends.
func (m *Master) WatchAddresses(ctx context.Context, every time.Duration, changed func([]Address)) {
	kv, ok := m.KV.(*store.EtcdKV)
	if !ok || !kv.Shared() {
		return
	}
	last := ""
	for {
		look, cancel := context.WithTimeout(ctx, every)
		as, err := Addresses(look, kv)
		cancel()
		if raw, _ := json.Marshal(as); err == nil && string(raw) != last {
			last = string(raw)
			changed(as)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(every):
		}
	}
}

const (
	leaderLook = time.Second     // how often a waiting master looks who leads
	leaderDial = 3 * time.Second // how long it tries to reach the leader
)

// PassThrough gives connections to the leader while this master, called self,
// waits for its turn.
type PassThrough struct {
	kv   *store.EtcdKV
	self string
	stop context.CancelFunc
	ctx  context.Context
	wg   sync.WaitGroup
	lns  []net.Listener

	mu     sync.Mutex
	leader Address
	conns  map[net.Conn]string // of clients -> the leader's address
}

// NewPassThrough starts to look for the leader. It returns nil when there can
// be no other master.
func (m *Master) NewPassThrough(self string) *PassThrough {
	kv, ok := m.KV.(*store.EtcdKV)
	if !ok || !kv.Shared() {
		return nil
	}
	p := &PassThrough{kv: kv, self: self, conns: map[net.Conn]string{}}
	p.ctx, p.stop = context.WithCancel(context.Background())
	p.wg.Go(func() {
		for {
			p.look()
			select {
			case <-p.ctx.Done():
				return
			case <-time.After(leaderLook):
			}
		}
	})
	return p
}

// look finds the leader, and ends the connections to an earlier one: they may
// hang there for minutes.
func (p *PassThrough) look() {
	ctx, cancel := context.WithTimeout(p.ctx, leaderDial)
	defer cancel()
	var now Address
	if name, err := p.kv.LeaderOf(ctx); err == nil && name != "" && name != p.self {
		if as, err := Addresses(ctx, p.kv); err == nil {
			if i := slices.IndexFunc(as, func(a Address) bool { return a.Name == name }); i >= 0 {
				now = as[i]
			}
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.leader = now
	for c, to := range p.conns {
		if to != now.API && to != now.Public {
			c.Close()
		}
	}
}

// Serve takes the connections of ln until Stop. Those of the public listener
// go to that of the leader and never to its private one, which does not limit
// who may do what from outside.
func (p *PassThrough) Serve(ln net.Listener, public bool) {
	if p == nil {
		return
	}
	p.lns = append(p.lns, ln)
	p.wg.Go(func() {
		for {
			c, err := ln.Accept()
			if p.ctx.Err() != nil {
				if err == nil {
					c.Close()
				}
				return
			}
			if err != nil {
				time.Sleep(50 * time.Millisecond) // such as too many open files
				continue
			}
			p.wg.Go(func() { p.pass(c, public) })
		}
	})
}

func (p *PassThrough) pass(c net.Conn, public bool) {
	defer c.Close()
	p.mu.Lock()
	to := p.leader.API
	if public {
		to = p.leader.Public
	}
	if to != "" {
		p.conns[c] = to
	}
	p.mu.Unlock()
	if to == "" {
		return // nobody leads: the client tries again
	}
	defer func() {
		p.mu.Lock()
		delete(p.conns, c)
		p.mu.Unlock()
	}()
	up, err := (&net.Dialer{Timeout: leaderDial}).DialContext(p.ctx, "tcp", to)
	if err != nil {
		return
	}
	defer up.Close()
	defer context.AfterFunc(p.ctx, func() { c.Close(); up.Close() })()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, err := io.Copy(up, c)
		if err != nil {
			up.Close()
			return
		}
		up.(*net.TCPConn).CloseWrite()
	}()
	if _, err := io.Copy(c, up); err == nil {
		if t, ok := c.(*net.TCPConn); ok {
			t.CloseWrite()
		}
	}
	// The leader has said all. A client that leaves its side open must not
	// hold this one.
	c.SetReadDeadline(time.Now().Add(leaderDial))
	<-done
}

// Stop ends all of it, and leaves the listeners open for this master to use.
func (p *PassThrough) Stop() {
	if p == nil {
		return
	}
	p.stop()
	for _, ln := range p.lns {
		if d, ok := ln.(interface{ SetDeadline(time.Time) error }); ok {
			d.SetDeadline(time.Now())
		}
	}
	p.wg.Wait()
	for _, ln := range p.lns {
		if d, ok := ln.(interface{ SetDeadline(time.Time) error }); ok {
			d.SetDeadline(time.Time{})
		}
	}
}

// ServerURLs are the API addresses for clients, of the public listeners or of
// the private ones.
func ServerURLs(as []Address, public bool) []string {
	var out []string
	for _, a := range as {
		h := a.API
		if public {
			h = a.Public
		}
		if h != "" {
			out = append(out, "https://"+strings.ToLower(h))
		}
	}
	return out
}
