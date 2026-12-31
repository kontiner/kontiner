package master

import (
	"context"
	"io"
	"net"
	"os"
	"reflect"
	"testing"
	"time"
)

func TestNewAddress(t *testing.T) {
	for _, tc := range []struct {
		advertise    []string
		listen, want string
	}{
		{[]string{"localhost", "127.0.0.1", "kt.example", "10.0.0.5"}, ":9433", "10.0.0.5:9433"},
		{[]string{"kt.example"}, "0.0.0.0:1", "kt.example:1"},
		{[]string{"fd00::1"}, ":9433", "[fd00::1]:9433"},
		{[]string{"localhost", "::1"}, ":9433", ""},
		{[]string{"10.0.0.5"}, "127.0.0.1:9433", ""},
	} {
		if a := NewAddress("m", tc.advertise, tc.listen, nil, ""); a.API != tc.want || a.Public != "" {
			t.Errorf("%v on %s: %+v", tc.advertise, tc.listen, a)
		}
	}
	a := NewAddress("m", []string{"localhost", "10.0.0.5"}, ":1", net.ParseIP("203.0.113.1"), ":2")
	if !reflect.DeepEqual(a, Address{Name: "m", API: "10.0.0.5:1", Public: "203.0.113.1:2", Hosts: []string{"10.0.0.5"}}) {
		t.Errorf("%+v", a)
	}
	b := Address{API: "10.0.0.6:1"}
	if got := ServerURLs([]Address{a, b}, true); !reflect.DeepEqual(got, []string{"https://203.0.113.1:2"}) {
		t.Errorf("the public list shows %v", got)
	}
}

// answerer says its name to each connection, after it was told something.
func answerer(t *testing.T, name string) net.Listener {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				b := make([]byte, 64)
				for {
					if _, err := c.Read(b); err != nil {
						return
					}
					io.WriteString(c, name)
				}
			}()
		}
	}()
	return ln
}

func ask(c net.Conn) string {
	c.SetDeadline(time.Now().Add(5 * time.Second))
	io.WriteString(c, "?")
	b := make([]byte, 64)
	n, _ := c.Read(b)
	return string(b[:n])
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for range 150 {
		if ok() {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal(what)
}

func TestPassThrough(t *testing.T) {
	srv := t.TempDir()
	host, err := Bootstrap(srv)
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()
	if err := host.Announce(Address{Name: "x", API: "10.0.0.1:1"}); err != nil {
		t.Fatal(err)
	}
	if host.NewPassThrough("x") != nil {
		t.Error("a single master looks for others")
	}
	ep, err := os.ReadFile(etcdDir(srv) + ".endpoint")
	if err != nil {
		t.Fatal(err)
	}
	open := func(name, api, public string) *Master {
		m, err := BootstrapWith(t.TempDir(), StoreOptions{EtcdEndpoints: []string{string(ep)}})
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Announce(Address{Name: name, API: api, Public: public, Hosts: []string{name}}); err != nil {
			t.Fatal(err)
		}
		return m
	}
	private1, private2 := answerer(t, "m1 private"), answerer(t, "m2 private")
	public2 := answerer(t, "m2 public")
	m1 := open("m1", private1.Addr().String(), "") // has no public listener
	m2 := open("m2", private2.Addr().String(), public2.Addr().String())
	m3 := open("m3", "127.0.0.1:1", "")
	defer m3.Close()
	if err := m1.Lead(context.Background(), "m1", nil); err != nil {
		t.Fatal(err)
	}

	listen := func() net.Listener {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { ln.Close() })
		return ln
	}
	private, public := listen(), listen()
	p := m3.NewPassThrough("m3")
	p.Serve(private, false)
	p.Serve(public, true)
	dial := func(ln net.Listener) net.Conn {
		c, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		return c
	}
	eventually(t, "it does not reach the leader", func() bool { return ask(dial(private)) == "m1 private" })
	if got := ask(dial(public)); got != "" {
		t.Errorf("the public port leads to %q, on a leader without one", got)
	}

	// Another one leads. An open connection to the old one, which still
	// answers, ends.
	open1 := dial(private)
	if got := ask(open1); got != "m1 private" {
		t.Fatalf("%q", got)
	}
	m1.Close()
	if err := m2.Lead(context.Background(), "m2", nil); err != nil {
		t.Fatal(err)
	}
	eventually(t, "it does not follow the leader", func() bool { return ask(dial(private)) == "m2 private" })
	if got := ask(open1); got != "" {
		t.Errorf("the connection to the old leader still answers %q", got)
	}
	if got := ask(dial(public)); got != "m2 public" {
		t.Errorf("public: %q", got)
	}

	// It takes its turn: the listener is its own now.
	last := dial(private)
	ask(last)
	p.Stop()
	if got := ask(last); got != "" {
		t.Errorf("passed on after Stop: %q", got)
	}
	go func() {
		if c, err := private.Accept(); err == nil {
			io.WriteString(c, "m3")
			c.Close()
		}
	}()
	if got := ask(dial(private)); got != "m3" {
		t.Errorf("after Stop: %q", got)
	}

	seen := make(chan int, 9)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go m2.WatchAddresses(ctx, 50*time.Millisecond, func(as []Address) { seen <- len(as) })
	if n := <-seen; n != 3 {
		t.Errorf("%d masters, want 3", n)
	}
	m4 := open("m4", "127.0.0.1:2", "")
	defer m4.Close()
	if n := <-seen; n != 4 {
		t.Errorf("%d masters after another came, want 4", n)
	}
	m2.Close()
}
