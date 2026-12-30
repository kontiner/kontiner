package traefik

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/savana-id/kontiner/internal/master"
)

// TestDeadNodeSmoke sends requests to a route with an instance on a node that
// is gone, through a real Traefik. It needs Docker with the image of kt setup
// traefik.
func TestDeadNodeSmoke(t *testing.T) {
	if os.Getenv("KONTINER_TRAEFIK_SMOKE") == "" {
		t.Skip("set KONTINER_TRAEFIK_SMOKE=1 to run with Docker")
	}
	good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body) // before the answer, which ends it
		if err != nil || r.URL.Path == "/error" {
			w.WriteHeader(http.StatusInternalServerError)
		}
		w.Write(body)
	}))
	defer good.Close()
	// Takes a request and goes away without an answer.
	var got atomic.Int32
	drops := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		got.Add(1)
		c, _, _ := w.(http.Hijacker).Hijack()
		c.Close()
	}))
	defer drops.Close()
	addr := func(s *httptest.Server) string { return s.Listener.Addr().String() }
	const gone = "192.0.2.1:8080" // TEST-NET-1: nothing answers
	route := func(host string, backends ...string) master.IngressRoute {
		r := master.IngressRoute{Box: host, Ingress: "web", Host: host, Path: "/"}
		for _, b := range backends {
			r.Backends = append(r.Backends, master.Backend{Address: b})
		}
		return r
	}
	raw, err := Dynamic(master.IngressConfig{Generation: 1, Routes: []master.IngressRoute{
		route("gone", addr(good), gone), route("fine", addr(good), addr(good)), route("drops", addr(drops), addr(drops))}}, nil)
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
	name := fmt.Sprintf("kontiner-deadnode-test-%d", os.Getpid())
	out, err := exec.Command("docker", "run", "-d", "--rm", "--name", name, "--network", "host", "--memory", "256m",
		"-v", conf+":/dynamic.yaml:ro", Image, "--entrypoints.web.address="+web, "--providers.file.filename=/dynamic.yaml").CombinedOutput()
	if err != nil {
		t.Fatalf("start Traefik: %v %s", err, out)
	}
	t.Cleanup(func() { exec.Command("docker", "rm", "-f", name).Run() })
	c := &http.Client{Timeout: 15 * time.Second}
	send := func(host, path, body string) (int, string, time.Duration) {
		req, _ := http.NewRequest(http.MethodPost, "http://"+web+path, strings.NewReader(body))
		req.Host = host
		start := time.Now()
		res, err := c.Do(req)
		if err != nil {
			return 0, err.Error(), time.Since(start)
		}
		defer res.Body.Close()
		b, _ := io.ReadAll(res.Body)
		return res.StatusCode, string(b), time.Since(start)
	}
	for end := time.Now().Add(20 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		if code, _, _ := send("gone", "/", ""); code == http.StatusOK {
			break
		}
		if time.Now().After(end) {
			t.Fatal("Traefik does not serve the route")
		}
	}

	// Under load, few requests meet the instance that is gone, and those are
	// tried again. By chance, all the tries of one can meet it.
	body := strings.Repeat("order ", 1000)
	var failed, waited atomic.Int32
	var wg sync.WaitGroup
	const n = 300
	for range n {
		wg.Go(func() {
			code, answer, took := send("gone", "/", body)
			if code != http.StatusOK || answer != body {
				failed.Add(1)
			} else if took >= DialTimeout {
				waited.Add(1)
			}
		})
		time.Sleep(20 * time.Millisecond)
	}
	wg.Wait()
	t.Logf("%d of %d requests failed, %d waited", failed.Load(), n, waited.Load())
	if failed.Load() > n/50 || waited.Load() == 0 || waited.Load() > n/10 {
		t.Error("want nearly all to succeed at once, and some to wait for the instance that is gone")
	}
	// Errors of the application do not take its instance away.
	for range 4 {
		send("fine", "/error", "")
	}
	if code, _, _ := send("fine", "/", body); code != http.StatusOK {
		t.Errorf("after errors of the application: %d", code)
	}
	// It received this one, so nobody may get it again.
	if code, _, _ := send("drops", "/", body); code != http.StatusBadGateway || got.Load() != 1 {
		t.Errorf("a request without an answer: %d, sent %d times", code, got.Load())
	}
}
