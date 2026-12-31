package masters

import (
	"crypto/tls"
	"crypto/x509"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/savana-id/kontiner/internal/ca"
)

type world struct {
	t    *testing.T
	ca   *ca.CA
	list []string
}

// server answers with its name, for the hosts in its certificate.
func (w *world) server(name, listen string, by *ca.CA, hosts ...string) *httptest.Server {
	w.t.Helper()
	var ips []net.IP
	for _, h := range hosts {
		ips = append(ips, net.ParseIP(h))
	}
	certPEM, keyPEM, err := by.IssueServerAt(name, nil, ips, time.Now())
	if err != nil {
		w.t.Fatal(err)
	}
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		w.t.Fatal(err)
	}
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		w.t.Fatal(err)
	}
	s := httptest.NewUnstartedServer(WithHeader(http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) { io.WriteString(rw, name) }),
		func() []string { return w.list }))
	s.Listener.Close()
	s.Listener, s.TLS = ln, &tls.Config{Certificates: []tls.Certificate{pair}}
	s.StartTLS()
	w.t.Cleanup(s.Close)
	return s
}

func (w *world) client(server string, known []string, learned func([]string)) *http.Client {
	w.t.Helper()
	pool := x509.NewCertPool()
	pool.AddCert(w.ca.Cert)
	tr, err := New(&http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool}, DisableKeepAlives: true}, server, known, learned)
	if err != nil {
		w.t.Fatal(err)
	}
	return &http.Client{Transport: tr, Timeout: 5 * time.Second}
}

func get(c *http.Client, u string) (string, error) {
	r, err := c.Get(u)
	if err != nil {
		return "", err
	}
	defer r.Body.Close()
	b, err := io.ReadAll(r.Body)
	return string(b), err
}

func newWorld(t *testing.T) *world {
	a, err := ca.Generate("test")
	if err != nil {
		t.Fatal(err)
	}
	return &world{t: t, ca: a}
}

func TestNextMaster(t *testing.T) {
	w := newWorld(t)
	m1, m2 := w.server("m1", "127.0.0.1:0", w.ca, "127.0.0.1"), w.server("m2", "127.0.0.2:0", w.ca, "127.0.0.2")
	w.list = []string{m1.URL, m2.URL}
	var learned []string
	c := w.client(m1.URL, nil, func(l []string) { learned = l })
	if got, err := get(c, m1.URL); err != nil || got != "m1" || !slices.Equal(learned, []string{m2.URL}) {
		t.Fatalf("%q %v, learned %v", got, err, learned)
	}
	m1.Close()
	// The host in the URL stays, and the other one proves its own.
	if got, err := get(c, m1.URL); err != nil || got != "m2" {
		t.Errorf("after the loss of m1: %q %v", got, err)
	}
	// A new process knows it from the start.
	if got, err := get(w.client(m1.URL, learned, nil), m1.URL); err != nil || got != "m2" {
		t.Errorf("with what was saved: %q %v", got, err)
	}
	m2.Close()
	if _, err := get(c, m1.URL); err == nil || !strings.Contains(err.Error(), "no master answers") ||
		!strings.Contains(err.Error(), "127.0.0.1") || !strings.Contains(err.Error(), "127.0.0.2") {
		t.Errorf("all are gone: %v", err)
	}
}

func TestSilentMaster(t *testing.T) {
	w := newWorld(t)
	silent, err := net.Listen("tcp", "127.0.0.1:0") // takes connections and says nothing
	if err != nil {
		t.Fatal(err)
	}
	defer silent.Close()
	m2 := w.server("m2", "127.0.0.2:0", w.ca, "127.0.0.2")
	u := "https://" + silent.Addr().String()
	c := w.client(u, []string{m2.URL}, nil)
	start := time.Now()
	if got, err := get(c, u); err != nil || got != "m2" || time.Since(start) > 2*time.Second {
		t.Errorf("%q %v after %s", got, err, time.Since(start))
	}
	start = time.Now()
	if _, err := get(c, u); err != nil || time.Since(start) > headStart {
		t.Errorf("it asks the silent one first again: %v after %s", err, time.Since(start))
	}
}

func TestStrangerIsNoMaster(t *testing.T) {
	w := newWorld(t)
	other := newWorld(t)
	for what, s := range map[string]*httptest.Server{
		"of another CA":         w.server("x", "127.0.0.2:0", other.ca, "127.0.0.2"),
		"with a different name": w.server("x", "127.0.0.2:0", w.ca, "127.0.0.9"),
	} {
		c := w.client("https://127.0.0.1:1", []string{s.URL}, nil)
		if got, err := get(c, "https://127.0.0.1:1"); err == nil {
			t.Errorf("a server %s answered: %q", what, got)
		}
	}
}

func TestLearnOnlyURLs(t *testing.T) {
	p := &peers{server: "10.0.0.1:9433"}
	var got []string
	p.learn = func(l []string) { got = l }
	p.heard([]string{"https://10.0.0.1:9433", "http://10.0.0.2:9433", "https://10.0.0.3:9433/x", " https://10.0.0.4:9433", "https://u@10.0.0.5", "", "https://10.0.0.4:9433"})
	if !slices.Equal(got, []string{"https://10.0.0.4:9433"}) {
		t.Errorf("learned %v", got)
	}
}
