package master

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/savana-id/kontiner/internal/ca"
	"github.com/savana-id/kontiner/internal/store"
)

func freePorts(t *testing.T, n int) []string {
	t.Helper()
	var out []string
	for range n {
		ln, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer ln.Close()
		out = append(out, ln.Addr().String())
	}
	return out
}

// handshake connects to a member as a client with the given identity (nil:
// none), and returns the member's certificate.
func handshake(addr string, id *tls.Certificate) (*x509.Certificate, error) {
	cfg := &tls.Config{InsecureSkipVerify: true} // the member has to refuse, not this side
	if id != nil {
		cfg.Certificates = []tls.Certificate{*id}
	}
	c, err := tls.DialWithDialer(&net.Dialer{Timeout: 5 * time.Second}, "tcp4", addr, cfg)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	// With TLS 1.3 a client learns only from the answer that it was refused.
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.Write([]byte("GET /version HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")); err != nil {
		return nil, err
	}
	b := make([]byte, 12)
	if _, err := c.Read(b); err != nil {
		return nil, err
	}
	if !strings.HasPrefix(string(b), "HTTP/1.1") {
		return nil, fmt.Errorf("answer %q", b)
	}
	return c.ConnectionState().PeerCertificates[0], nil
}

func pairOf(t *testing.T, certPEM, keyPEM []byte, err error) *tls.Certificate {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	p, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	return &p
}

func TestEtcdMembers(t *testing.T) {
	addrs := freePorts(t, 3)
	members := map[string]string{"m1": addrs[0], "m2": addrs[1], "m3": addrs[2]}
	dirs := map[string]string{}
	etcdCA, err := ca.Generate(etcdCACommonName)
	if err != nil {
		t.Fatal(err)
	}
	for name := range members {
		dirs[name] = t.TempDir()
		if err := etcdCA.SaveTo(etcdPKIDir(dirs[name])); err != nil {
			t.Fatal(err)
		}
	}
	type opened struct {
		name string
		kv   *store.EtcdKV
		err  error
	}
	open := func(name string) opened {
		kv, err := openState(dirs[name], StoreOptions{Peers: &EtcdPeers{Name: name, Listen: members[name], Members: members}})
		return opened{name, kv, err}
	}
	got := make(chan opened, 3)
	for name := range members {
		go func() { got <- open(name) }()
	}
	kvs := map[string]*store.EtcdKV{}
	for range members {
		o := <-got
		if o.err != nil {
			t.Fatalf("%s: %v", o.name, o.err)
		}
		kvs[o.name] = o.kv
	}
	defer func() {
		for _, kv := range kvs {
			kv.Close()
		}
	}()

	rev, err := kvs["m1"].Put("node/a", []byte("1"), 0)
	if err != nil {
		t.Fatal(err)
	}
	if it, err := kvs["m3"].Get("node/a"); err != nil || string(it.Value) != "1" {
		t.Fatalf("read on another member: %+v %v", it, err)
	}
	if _, err := kvs["m2"].Put("node/a", []byte("2"), rev-1); !errors.Is(err, store.ErrConflict) {
		t.Errorf("stale write on another member: %v", err)
	}

	// Who gets in.
	cluster, err := ca.Generate(caCommonName)
	if err != nil {
		t.Fatal(err)
	}
	peer := func(c *ca.CA) *tls.Certificate {
		crt, key, err := c.IssuePeerAt("m2", nil, []net.IP{net.IPv4(127, 0, 0, 1)}, time.Now())
		return pairOf(t, crt, key, err)
	}
	worker := func() *tls.Certificate {
		crt, key, err := cluster.IssueClient("w1", ca.RoleOperator)
		return pairOf(t, crt, key, err)
	}
	for what, id := range map[string]*tls.Certificate{"nobody": nil, "an operator of the cluster": worker(), "a peer of another CA": peer(cluster)} {
		if _, err := handshake(addrs[0], id); err == nil {
			t.Errorf("%s gets in", what)
		}
	}
	before, err := handshake(addrs[0], peer(etcdCA))
	if err != nil {
		t.Fatalf("a member is refused: %v", err)
	}
	if c, err := net.DialTimeout("tcp4", addrs[0], time.Second); err == nil {
		_ = c.SetDeadline(time.Now().Add(5 * time.Second))
		fmt.Fprint(c, "GET /members HTTP/1.1\r\nHost: x\r\n\r\n")
		b := make([]byte, 64)
		if n, _ := c.Read(b); strings.HasPrefix(string(b[:n]), "HTTP/1.1 200") {
			t.Error("answers without TLS")
		}
		c.Close()
	}

	// A certificate that is due is replaced while the member runs.
	p := &EtcdPeers{Name: "m1", Listen: addrs[0], Members: members}
	if _, err := p.prepare(dirs["m1"], time.Now()); err != nil {
		t.Fatal(err)
	}
	if same, err := handshake(addrs[0], peer(etcdCA)); err != nil || same.SerialNumber.Cmp(before.SerialNumber) != 0 {
		t.Errorf("replaced before it is due (%v)", err)
	}
	if _, err := p.prepare(dirs["m1"], before.NotAfter.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	// It starts in the future here, which this side does not check.
	if next, err := handshake(addrs[0], peer(etcdCA)); err != nil || next.SerialNumber.Cmp(before.SerialNumber) == 0 {
		t.Errorf("not replaced (%v)", err)
	}
	if fi, err := os.Stat(filepath.Join(etcdPKIDir(dirs["m1"]), "peer.pem")); err != nil || fi.Mode().Perm() != 0o600 {
		t.Errorf("%v %v", fi, err)
	}
	if err := os.Remove(filepath.Join(etcdPKIDir(dirs["m1"]), "peer.pem")); err != nil {
		t.Fatal(err)
	}
	if _, err := p.prepare(dirs["m1"], time.Now()); err != nil {
		t.Fatal(err)
	}

	// Two of three go on, one alone does not, and the third comes back.
	kvs["m3"].Close()
	if _, err := kvs["m1"].Put("node/b", []byte("1"), 0); err != nil {
		t.Fatalf("with two of three: %v", err)
	}
	back := open("m3")
	if back.err != nil {
		t.Fatal(back.err)
	}
	kvs["m3"] = back.kv
	if it, err := back.kv.Get("node/b"); err != nil || string(it.Value) != "1" {
		t.Errorf("after a restart: %+v %v", it, err)
	}
}

func TestEtcdPeersRefuse(t *testing.T) {
	good := map[string]string{"m1": "127.0.0.1:1", "m2": "127.0.0.1:2"}
	for _, tc := range []struct {
		o    StoreOptions
		want string
	}{
		{StoreOptions{Peers: &EtcdPeers{Name: "m1", Listen: "127.0.0.1:1", Members: good, Existing: true}}, "copy it from another master"},
		{StoreOptions{Peers: &EtcdPeers{Name: "m9", Listen: "127.0.0.1:1", Members: good}}, "m9"},
		{StoreOptions{Peers: &EtcdPeers{Name: "m1", Listen: "nowhere", Members: good}}, "peer address"},
		{StoreOptions{EtcdEndpoints: []string{"http://127.0.0.1:1"}, Peers: &EtcdPeers{}}, "members of its own"},
	} {
		kv, err := openState(t.TempDir(), tc.o)
		if err == nil {
			kv.Close()
		}
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%+v: %v, want %q", tc.o.Peers, err, tc.want)
		}
	}
}
