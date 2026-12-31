// Package masters connects a client of the API to any of several masters. It
// learns their addresses from the answers of the one it knows.
package masters

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"
)

// Header lists the masters in every answer of one of several: their URLs, with
// commas between them.
const Header = "Kontiner-Masters"

const (
	maxMasters = 16
	// headStart is what an address gets before the next one is tried beside
	// it. A host that is off does not refuse, it just never answers.
	headStart        = 500 * time.Millisecond
	handshakeTimeout = 10 * time.Second
	// tryTime is for connecting to one of several. While one hangs, another
	// may just have begun to lead, and is only asked again after this.
	tryTime = 3 * time.Second
)

// WithHeader adds the list to the answers of h.
func WithHeader(h http.Handler, list func() []string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if l := list(); len(l) > 0 {
			w.Header().Set(Header, strings.Join(l, ","))
		}
		h.ServeHTTP(w, r)
	})
}

// Transport is an http.Transport for one cluster. The host in the URL of a
// request does not matter: it goes to a master that answers. Each one must
// prove with a certificate of the cluster CA that it is the host asked.
type Transport struct {
	*http.Transport
	peers *peers
}

type peers struct {
	server string // host:port the user gave
	dial   func(ctx context.Context, network, addr string) (net.Conn, error)
	learn  func([]string)

	mu   sync.Mutex
	more []string // host:port of others
	last string   // the one that answered last
}

// New makes tr try the server and, when it does not answer, the others in
// known. learned, if not nil, gets the others when an answer names different
// ones. tr must have its TLSClientConfig.
func New(tr *http.Transport, server string, known []string, learned func([]string)) (*Transport, error) {
	addr, err := hostPort(server)
	if err != nil {
		return nil, err
	}
	p := &peers{server: addr, dial: tr.DialContext, learn: learned}
	if p.dial == nil {
		p.dial = (&net.Dialer{Timeout: 5 * time.Second}).DialContext
	}
	p.more = p.others(known)
	t := &Transport{Transport: tr, peers: p}
	tr.DialTLSContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		return p.connect(ctx, network, tr.TLSClientConfig)
	}
	return t, nil
}

// Clone has its own connections and settings, and the same masters.
func (t *Transport) Clone() *Transport {
	tr := t.Transport.Clone()
	tr.DialTLSContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		return t.peers.connect(ctx, network, tr.TLSClientConfig)
	}
	return &Transport{Transport: tr, peers: t.peers}
}

// RoundTrip implements http.RoundTripper.
func (t *Transport) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := t.Transport.RoundTrip(r)
	if err == nil {
		if h := resp.Header.Get(Header); h != "" {
			t.peers.heard(strings.Split(h, ","))
		}
	}
	return resp, err
}

func hostPort(server string) (string, error) {
	u, err := url.Parse(strings.TrimSpace(server))
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || strings.Trim(u.Path, "/") != "" || u.User != nil {
		return "", fmt.Errorf("server %q must be https://HOST[:PORT]", server)
	}
	port := u.Port()
	if port == "" {
		port = "443"
	}
	return net.JoinHostPort(strings.ToLower(u.Hostname()), port), nil
}

func (p *peers) others(urls []string) []string {
	var out []string
	for _, u := range urls {
		if a, err := hostPort(u); err == nil && a != p.server && !slices.Contains(out, a) && len(out) < maxMasters {
			out = append(out, a)
		}
	}
	slices.Sort(out)
	return out
}

func (p *peers) heard(urls []string) {
	more := p.others(urls)
	p.mu.Lock()
	same := slices.Equal(more, p.more)
	p.more = more
	p.mu.Unlock()
	if same || p.learn == nil {
		return
	}
	out := make([]string, len(more))
	for i, a := range more {
		out[i] = "https://" + a
	}
	p.learn(out)
}

func (p *peers) order() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	all := append([]string{p.server}, p.more...)
	if i := slices.Index(all, p.last); i > 0 {
		all = slices.Insert(slices.Delete(all, i, i+1), 0, p.last)
	}
	return all
}

// connect returns the first connection on which a master proves itself. No
// request is sent before, so trying the next one repeats nothing.
func (p *peers) connect(ctx context.Context, network string, conf *tls.Config) (net.Conn, error) {
	addrs := p.order()
	if len(addrs) == 1 {
		return p.one(ctx, network, addrs[0], conf)
	}
	type result struct {
		c    net.Conn
		addr string
		err  error
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	results := make(chan result, len(addrs))
	started, pending := 0, 0
	next := func() {
		addr := addrs[started]
		started++
		pending++
		go func() {
			ctx, cancel := context.WithTimeout(ctx, tryTime)
			defer cancel()
			c, err := p.one(ctx, network, addr, conf)
			results <- result{c, addr, err}
		}()
	}
	next()
	timer := time.NewTimer(headStart)
	defer timer.Stop()
	var errs []error
	for {
		select {
		case <-timer.C:
			if started < len(addrs) {
				next()
				timer.Reset(headStart)
			}
		case r := <-results:
			pending--
			if r.err == nil {
				p.mu.Lock()
				p.last = r.addr
				p.mu.Unlock()
				go func() { // the slower ones
					for range pending {
						if r := <-results; r.err == nil {
							r.c.Close()
						}
					}
				}()
				return r.c, nil
			}
			errs = append(errs, fmt.Errorf("%s: %w", r.addr, r.err))
			if started < len(addrs) {
				next()
				timer.Reset(headStart)
			} else if pending == 0 {
				return nil, fmt.Errorf("no master answers: %w", errors.Join(errs...))
			}
		}
	}
}

func (p *peers) one(ctx context.Context, network, addr string, conf *tls.Config) (net.Conn, error) {
	raw, err := p.dial(ctx, network, addr)
	if err != nil {
		return nil, err
	}
	conf = conf.Clone()
	conf.ServerName, _, _ = net.SplitHostPort(addr)
	c := tls.Client(raw, conf)
	ctx, cancel := context.WithTimeout(ctx, handshakeTimeout)
	defer cancel()
	if err := c.HandshakeContext(ctx); err != nil {
		raw.Close()
		return nil, err
	}
	return c, nil
}
