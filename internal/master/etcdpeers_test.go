package master

import (
	"context"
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
	addrs := freePorts(t, 4)
	members := map[string]string{"m1": addrs[0], "m2": addrs[1], "m3": addrs[2]}
	dirs := map[string]string{"m1": t.TempDir(), "m2": t.TempDir(), "m3": t.TempDir()}
	kvs := map[string]*store.EtcdKV{}
	defer func() {
		for _, kv := range kvs {
			kv.Close()
		}
	}()
	open := func(name string, join map[string]string) error {
		kv, err := openState(dirs[name], StoreOptions{Peers: &EtcdPeers{Name: name, Address: members[name], Join: join}})
		if err == nil {
			kvs[name] = kv
		}
		return err
	}
	list := func(name string) string {
		t.Helper()
		ms, err := kvs[name].Members()
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, m := range ms {
			out = append(out, fmt.Sprintf("%s=%s,%v", m.Name, m.Address, m.Voting))
		}
		return strings.Join(out, " ")
	}

	// It starts as the only one, without an address, and has data.
	first, err := openState(dirs["m1"], StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := first.Put("node/old", []byte("1"), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := first.AddMember("m2", addrs[1]); err == nil || !strings.Contains(err.Error(), "no address for others yet") {
		t.Errorf("add to one that cannot be reached: %v", err)
	}
	first.Close()
	if err := open("m1", nil); err != nil {
		t.Fatal(err)
	}
	etcdCA, _, err := ca.LoadFrom(etcdPKIDir(dirs["m1"]))
	if err != nil {
		t.Fatal(err)
	}

	// One that is added and never starts stops nothing.
	if _, err := kvs["m1"].AddMember("gone", addrs[3]); err != nil {
		t.Fatal(err)
	}
	if _, err := kvs["m1"].Put("node/meanwhile", []byte("1"), 0); err != nil {
		t.Fatalf("a member that did not start stops the others: %v", err)
	}
	if _, err := kvs["m1"].AddMember("m2", addrs[1]); err == nil || !strings.Contains(err.Error(), "has not joined yet") {
		t.Errorf("a second one at the same time: %v", err)
	}
	if _, err := kvs["m1"].RemoveMember(addrs[3]); err != nil {
		t.Fatal(err)
	}
	join := map[string]string{}
	for _, name := range []string{"m2", "m3"} {
		if err := open(name, map[string]string{"m1": addrs[0]}); err == nil || !strings.Contains(err.Error(), "kt master keys") {
			t.Fatalf("%s without keys: %v", name, err)
		}
		if err := etcdCA.SaveTo(etcdPKIDir(dirs[name])); err != nil {
			t.Fatal(err)
		}
		for range 2 { // asked again, it answers the same
			ms, err := kvs["m1"].AddMember(name, members[name])
			if err != nil {
				t.Fatal(err)
			}
			clear(join)
			for _, m := range ms {
				join[m.Name] = m.Address
			}
		}
		if err := open(name, join); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if it, err := kvs[name].Get("node/old"); err != nil || string(it.Value) != "1" {
			t.Fatalf("%s has not the state: %v", name, err)
		}
	}
	want := fmt.Sprintf("m1=%s,true m2=%s,true m3=%s,true", addrs[0], addrs[1], addrs[2])
	if got := list("m2"); got != want {
		t.Errorf("members %s\nwant    %s", got, want)
	}
	if _, err := kvs["m1"].AddMember("m3", addrs[3]); err == nil || !strings.Contains(err.Error(), "a member already") {
		t.Errorf("a name twice: %v", err)
	}
	if _, err := kvs["m1"].RemoveMember("m1"); err == nil {
		t.Error("it removed itself")
	}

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
	p := &EtcdPeers{Name: "m1", Address: addrs[0]}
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
	if err := open("m3", nil); err != nil { // it has joined before
		t.Fatal(err)
	}
	if it, err := kvs["m3"].Get("node/b"); err != nil || string(it.Value) != "1" {
		t.Errorf("after a restart: %+v %v", it, err)
	}

	// The lease works through a member that does not lead etcd too, and one
	// that is removed while it waits gives up.
	if err := kvs["m2"].Lead(context.Background(), "m2", nil); err != nil {
		t.Fatal(err)
	}
	if l, err := kvs["m3"].Leader(); err != nil || l != "m2" {
		t.Errorf("leader %q %v", l, err)
	}
	waited := make(chan error, 1)
	go func() { waited <- kvs["m3"].Lead(context.Background(), "m3", nil) }()
	time.Sleep(300 * time.Millisecond)
	if _, err := kvs["m1"].RemoveMember("m3"); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-waited:
		if !errors.Is(err, store.ErrEtcdUnavailable) || !strings.Contains(err.Error(), "no member any more") {
			t.Errorf("removed: %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Error("a removed member waits on")
	}

	// Two are left, and one of them is lost for good.
	for _, name := range []string{"m3", "m2", "m1"} {
		kvs[name].Close()
		delete(kvs, name)
	}
	if _, err := openState(dirs["m1"], StoreOptions{}); err == nil || !strings.Contains(err.Error(), "one of several") {
		t.Errorf("opened without its address: %v", err)
	}
	if err := ResetMembers(dirs["m1"]); err != nil {
		t.Fatal(err)
	}
	kv, err := openState(dirs["m1"], StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	kvs["m1"] = kv
	if it, err := kv.Get("node/b"); err != nil || string(it.Value) != "1" {
		t.Errorf("after a reset: %+v %v", it, err)
	}
	if ms, err := kv.Members(); err != nil || len(ms) != 1 || ms[0].Address != "" {
		t.Errorf("after a reset: %+v %v", ms, err)
	}
}

func TestEtcdPeersRefuse(t *testing.T) {
	peers := func(name, addr string, join map[string]string) StoreOptions {
		return StoreOptions{Peers: &EtcdPeers{Name: name, Address: addr, Join: join}}
	}
	external := peers("m1", "127.0.0.1:1", nil)
	external.EtcdEndpoints = []string{"http://127.0.0.1:1"}
	for _, tc := range []struct {
		o    StoreOptions
		want string
	}{
		{peers("m2", "127.0.0.1:1", map[string]string{"m1": "127.0.0.1:2"}), "kt master keys"},
		{peers("m=1", "127.0.0.1:1", nil), "want a word"},
		{peers("m1", "nowhere", nil), "must be host:port"},
		{peers("m1", "0.0.0.0:9436", nil), "no address that other masters can reach"},
		{external, "members of its own"},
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
