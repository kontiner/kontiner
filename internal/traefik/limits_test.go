package traefik

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/savana-id/kontiner/internal/manifest"
	"github.com/savana-id/kontiner/internal/master"
)

func TestLimits(t *testing.T) {
	two := []master.Backend{{Address: "10.0.0.1:80"}, {Address: "10.0.0.2:80"}}
	raw, err := Dynamic(master.IngressConfig{Routes: []master.IngressRoute{
		{Box: "a", Ingress: "web", Host: "a", Backends: two, Limits: &manifest.IngressLimits{RequestsPerSecond: 5, RequestsAtOnce: 9}},
		{Box: "b", Ingress: "web", Host: "b", Backends: two[:1], Limits: &manifest.IngressLimits{RequestsPerSecond: 5, Burst: 50}},
		{Box: "c", Ingress: "web", Host: "c", Backends: two[:1]},
	}}, []master.TLSPair{{Host: "a", Cert: []byte("c"), Key: []byte("k")}})
	if err != nil {
		t.Fatal(err)
	}
	var out struct {
		HTTP struct {
			Routers     map[string]struct{ Middlewares []string }
			Middlewares map[string]struct {
				RateLimit   *struct{ Average, Burst int }
				InFlightReq *struct{ Amount int }
			}
		}
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	for router, want := range map[string][]string{
		"a_web": {"kontiner-https"}, "a_web-tls": {"a_web_rate", "a_web_atonce", retry}, "b_web": {"b_web_rate"}, "c_web": nil,
	} {
		if got := out.HTTP.Routers[router].Middlewares; !slices.Equal(got, want) {
			t.Errorf("%s: %v, want %v", router, got, want)
		}
	}
	m := out.HTTP.Middlewares
	if a, b := m["a_web_rate"].RateLimit, m["b_web_rate"].RateLimit; a == nil || b == nil || a.Average != 5 || a.Burst != 5 || b.Burst != 50 {
		t.Errorf("rates: %s", raw)
	}
	if a := m["a_web_atonce"].InFlightReq; a == nil || a.Amount != 9 || len(m) != 6 {
		t.Errorf("at once: %s", raw)
	}
}

// TestLimitsSmoke sends requests of several clients through a real Traefik,
// with the PROXY protocol, as the agent does. It needs Docker.
func TestLimitsSmoke(t *testing.T) {
	if os.Getenv("KONTINER_TRAEFIK_SMOKE") == "" {
		t.Skip("set KONTINER_TRAEFIK_SMOKE=1 to run with Docker")
	}
	hold := make(chan struct{})
	app := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/hold" {
			<-hold
		}
	}))
	defer app.Close()
	route := func(host string, l *manifest.IngressLimits) master.IngressRoute {
		return master.IngressRoute{Box: host, Ingress: "web", Host: host, Path: "/", Limits: l, Backends: []master.Backend{{Address: app.Listener.Addr().String()}}}
	}
	raw, err := Dynamic(master.IngressConfig{Generation: 1, Routes: []master.IngressRoute{route("free", nil),
		route("rate", &manifest.IngressLimits{RequestsPerSecond: 1, Burst: 5}), route("atonce", &manifest.IngressLimits{RequestsAtOnce: 3})}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	conf := filepath.Join(t.TempDir(), "dynamic.yaml")
	if err := os.WriteFile(conf, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	web := l.Addr().String()
	l.Close()
	name := fmt.Sprintf("kontiner-limits-test-%d", os.Getpid())
	out, err := exec.Command("docker", "run", "-d", "--rm", "--name", name, "--network", "host", "--memory", "256m",
		"-v", conf+":/dynamic.yaml:ro", Image, "--entrypoints.web.address="+web, "--entrypoints.web.proxyprotocol.insecure=true",
		"--providers.file.filename=/dynamic.yaml").CombinedOutput()
	if err != nil {
		t.Fatalf("start Traefik: %v %s", err, out)
	}
	t.Cleanup(func() { exec.Command("docker", "rm", "-f", name).Run() })

	send := func(client, host, path string) (int, string) {
		c, err := net.Dial("tcp", web)
		if err != nil {
			return 0, ""
		}
		defer c.Close()
		c.SetDeadline(time.Now().Add(10 * time.Second))
		family, to := "TCP4", "192.0.2.9"
		if net.ParseIP(client).To4() == nil {
			family, to = "TCP6", "2001:db8::9"
		}
		// What a client writes about itself must not count.
		fmt.Fprintf(c, "PROXY %s %s %s 4000 80\r\nGET %s HTTP/1.1\r\nHost: %s\r\nX-Forwarded-For: 8.8.8.%d\r\nConnection: close\r\n\r\n",
			family, client, to, path, host, time.Now().UnixNano()%250)
		res, err := http.ReadResponse(bufio.NewReader(c), nil)
		if err != nil {
			return 0, ""
		}
		defer res.Body.Close()
		io.Copy(io.Discard, res.Body)
		return res.StatusCode, res.Header.Get("Retry-After")
	}
	for end := time.Now().Add(20 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		if code, _ := send("192.0.2.1", "free", "/"); code == http.StatusOK {
			break
		}
		if time.Now().After(end) {
			t.Fatal("Traefik does not serve the route")
		}
	}
	allowed := func(host string, clients ...string) (ok int, after string) {
		for i := range 12 {
			code, retryAfter := send(clients[i%len(clients)], host, "/")
			if code == http.StatusOK {
				ok++
			} else if after = retryAfter; code != http.StatusTooManyRequests {
				t.Errorf("%s: got %d", host, code)
			}
		}
		return ok, after
	}
	if ok, _ := allowed("free", "192.0.2.1"); ok != 12 {
		t.Errorf("without limits: %d of 12", ok)
	}
	if ok, after := allowed("rate", "192.0.2.1"); ok < 5 || ok > 7 || after == "" {
		t.Errorf("one client: %d of 12, Retry-After %q", ok, after)
	}
	if code, _ := send("192.0.2.2", "rate", "/"); code != http.StatusOK {
		t.Errorf("another client: %d", code)
	}
	if ok, _ := allowed("rate", "2001:db8:1:1::1", "2001:db8:1:1::2", "2001:db8:1:1:ffff::3"); ok < 5 || ok > 7 {
		t.Errorf("one client with several addresses: %d of 12", ok)
	}
	if code, _ := send("2001:db8:1:2::1", "rate", "/"); code != http.StatusOK {
		t.Errorf("another IPv6 client: %d", code)
	}

	held := make(chan int)
	for range 3 {
		go func() { code, _ := send("192.0.2.1", "atonce", "/hold"); held <- code }()
	}
	time.Sleep(time.Second)
	if code, _ := send("192.0.2.1", "atonce", "/"); code != http.StatusTooManyRequests {
		t.Errorf("a fourth request at once: %d", code)
	}
	if code, _ := send("192.0.2.2", "atonce", "/"); code != http.StatusOK {
		t.Errorf("another client meanwhile: %d", code)
	}
	close(hold)
	for range 3 {
		if code := <-held; code != http.StatusOK {
			t.Errorf("held: %d", code)
		}
	}
	if code, _ := send("192.0.2.1", "atonce", "/"); code != http.StatusOK {
		t.Errorf("after they ended: %d", code)
	}
}
