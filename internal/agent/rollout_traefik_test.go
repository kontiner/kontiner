package agent

import (
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/savana-id/kontiner/internal/ca"
	"github.com/savana-id/kontiner/internal/instance"
	"github.com/savana-id/kontiner/internal/manifest"
	"github.com/savana-id/kontiner/internal/master"
	"github.com/savana-id/kontiner/internal/operation"
	"github.com/savana-id/kontiner/internal/traefik"
)

const routedBox = `apiVersion: kontiner.io/v1alpha1
kind: Box
metadata: {name: web}
spec: {members: [{kind: Workload, name: web}, {kind: Service, name: web}, {kind: Ingress, name: web}]}
---
apiVersion: kontiner.io/v1alpha1
kind: Workload
metadata: {name: web}
spec:
  image: registry.lab.example/web:TAG
  replicas: 1
  resources: {requests: {cpu: 100m, memory: 64Mi}}
  readiness: {path: /, port: PORT}
  scaling: {mode: manual}
---
apiVersion: kontiner.io/v1alpha1
kind: Service
metadata: {name: web}
spec: {workload: web, protocol: http, port: 80, targetPort: PORT}
---
apiVersion: kontiner.io/v1alpha1
kind: Ingress
metadata: {name: web}
spec: {host: web.lab.example, path: /, service: web, tlsRef: web-tls}
`

// loopback hands out addresses for the instances of httpExec.
var loopback atomic.Uint32

// httpExec runs each instance as an HTTP server on a loopback address of its
// own. An instance that stops refuses new connections at once, as a process
// that ends on SIGTERM does.
type httpExec struct {
	port    int
	linger  time.Duration // an instance keeps serving this long after Stop
	changed chan struct{}

	mu    sync.Mutex
	inst  map[string]*httpInstance
	ready map[string]time.Time
	stops map[string]time.Time // when Stop was first asked for
}

type httpInstance struct {
	st  ExecStatus
	srv *http.Server
}

func (e *httpExec) Changed() <-chan struct{} { return e.changed }

// set changes a status, and wakes the syncer as the real executor does.
func (e *httpExec) set(id string, how func(*ExecStatus)) {
	e.mu.Lock()
	if in, ok := e.inst[id]; ok {
		how(&in.st)
	}
	e.mu.Unlock()
	select {
	case e.changed <- struct{}{}:
	default:
	}
}

func (e *httpExec) Start(_ context.Context, a master.Assignment) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, ok := e.inst[a.InstanceID]; ok {
		return nil
	}
	n := loopback.Add(1)
	ip := fmt.Sprintf("127.77.%d.%d", n/250, n%250+1)
	l, err := net.Listen("tcp", net.JoinHostPort(ip, strconv.Itoa(e.port)))
	if err != nil {
		return err
	}
	id := a.InstanceID
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, id) })}
	go srv.Serve(l)
	e.inst[id] = &httpInstance{st: ExecStatus{InstanceID: id, Phase: instance.PhaseStarting, IP: ip}, srv: srv}
	time.AfterFunc(300*time.Millisecond, func() {
		e.set(id, func(st *ExecStatus) {
			if st.Phase == instance.PhaseStarting {
				st.Phase, st.Ready, e.ready[id] = instance.PhaseReady, true, time.Now()
			}
		})
	})
	return nil
}

func (e *httpExec) Stop(_ context.Context, id string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	in, ok := e.inst[id]
	if _, asked := e.stops[id]; !ok || asked {
		return nil
	}
	e.stops[id] = time.Now()
	go func() {
		time.Sleep(e.linger)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		in.srv.Shutdown(ctx)
		e.set(id, func(st *ExecStatus) { st.Phase, st.Ready, st.VolumesUnmounted = instance.PhaseStopped, false, true })
	}()
	return nil
}

func (e *httpExec) Forget(id string) { e.mu.Lock(); delete(e.inst, id); e.mu.Unlock() }

func (e *httpExec) Instances() (out []ExecStatus) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, in := range e.inst {
		out = append(out, in.st)
	}
	return out
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

// routedLab is a master, one worker, and a real Traefik in Docker with the
// configuration of kt setup traefik, but for the ports.
type routedLab struct {
	*lab
	ex       *httpExec
	web, api int // ports of Traefik: HTTPS and its API

	mu     sync.Mutex
	loaded map[uint64]time.Time // when Traefik had each generation
}

func newRoutedLab(t *testing.T, linger time.Duration) *routedLab {
	t.Helper()
	l := &routedLab{lab: newLab(t), web: freePort(t), api: freePort(t), loaded: map[uint64]time.Time{}}
	l.ex = &httpExec{port: freePort(t), linger: linger, changed: make(chan struct{}, 1),
		inst: map[string]*httpInstance{}, ready: map[string]time.Time{}, stops: map[string]time.Time{}}
	dir := t.TempDir()
	if err := l.join("w1", dir, nil); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	run := func(f func()) { wg.Add(1); go func() { defer wg.Done(); f() }() }
	t.Cleanup(func() {
		cancel()
		wg.Wait()
		for _, in := range l.ex.inst {
			in.srv.Close()
		}
	})
	s := syncerFor(t, dir, l.ex, &bytes.Buffer{})
	run(func() { s.Run(ctx) })
	run(func() { (&master.Controller{M: l.m}).Run(ctx) })
	l.startTraefik()
	run(func() { l.follow(ctx) })
	return l
}

func (l *routedLab) startTraefik() {
	t := l.t
	t.Helper()
	cert, key, err := l.m.CA.IssueClientFor("traefik", ca.RoleIngress, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := traefik.Manifest(traefik.Options{MasterURL: l.srv.URL, CA: string(l.m.CA.CertPEM()), Cert: string(cert), Key: string(key)})
	if err != nil {
		t.Fatal(err)
	}
	b, err := manifest.Parse(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	conf := t.TempDir()
	os.Mkdir(filepath.Join(conf, "kontiner"), 0o755)
	for _, p := range []string{traefik.StaticConfig, traefik.CAFile, traefik.CertFile, traefik.KeyFile} {
		text := traefik.FileContent(*b, p)
		if p == traefik.StaticConfig {
			for from, to := range map[int]int{traefik.WebPort: freePort(t), traefik.WebSecurePort: l.web, traefik.APIPort: l.api} {
				old := fmt.Sprintf(`address: ":%d"`, from)
				if !strings.Contains(text, old) {
					t.Fatalf("no %s in Traefik's configuration", old)
				}
				text = strings.Replace(text, old, fmt.Sprintf(`address: "127.0.0.1:%d"`, to), 1)
			}
		}
		if err := os.WriteFile(filepath.Join(conf, strings.TrimPrefix(p, "/etc/traefik/")), []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	name := fmt.Sprintf("kontiner-rollout-test-%d-%d", os.Getpid(), l.web)
	out, err := exec.Command("docker", "run", "-d", "--rm", "--name", name, "--network", "host", "--memory", "256m",
		"-v", conf+":/etc/traefik:ro", traefik.Image, "--configFile="+traefik.StaticConfig).CombinedOutput()
	if err != nil {
		t.Fatalf("start Traefik: %v %s", err, out)
	}
	t.Cleanup(func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		if len(l.loaded) == 0 {
			logs, _ := exec.Command("docker", "logs", "--tail", "5", name).CombinedOutput()
			t.Logf("Traefik: %s", logs)
		}
		exec.Command("docker", "rm", "-f", name).Run()
	})
}

// follow notes when Traefik loads a generation, and acknowledges it at the
// pace of a worker.
func (l *routedLab) follow(ctx context.Context) {
	var last, acked uint64
	next := time.Now()
	url := strings.Replace(traefik.GenerationURL("127.0.0.1"), fmt.Sprintf(":%d/", traefik.APIPort), fmt.Sprintf(":%d/", l.api), 1)
	for ctx.Err() == nil {
		time.Sleep(20 * time.Millisecond)
		res, err := http.Get(url)
		if err != nil {
			continue
		}
		body, _ := io.ReadAll(res.Body)
		res.Body.Close()
		if gen, err := traefik.LoadedGeneration(body); err == nil && gen != last {
			last = gen
			l.mu.Lock()
			l.loaded[gen] = time.Now()
			l.mu.Unlock()
		}
		if last != acked && time.Now().After(next) {
			if _, err := l.m.AckIngress("a", "", last); err == nil {
				acked = last
			}
			next = time.Now().Add(2 * time.Second)
		}
	}
}

func (l *routedLab) deploy(tag string) string {
	l.t.Helper()
	b, err := manifest.Parse(strings.NewReader(strings.NewReplacer("TAG", tag, "PORT", strconv.Itoa(l.ex.port)).Replace(routedBox)))
	if err != nil {
		l.t.Fatal(err)
	}
	res, err := l.m.ApplyBox(b, "", "test")
	if err != nil {
		l.t.Fatal(err)
	}
	return res.Operation.ID
}

func (l *routedLab) wait(op string) {
	l.t.Helper()
	for end := time.Now().Add(40 * time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		o, err := l.m.Operations.Get(op)
		if err != nil {
			l.t.Fatal(err)
		}
		if o.Phase == operation.Succeeded {
			return
		}
		if o.Phase.Terminal() {
			l.t.Fatalf("%s: %s", o.Phase, o.Reason)
		}
	}
	l.t.Fatal("the rollout did not finish")
}

type answer struct {
	at   time.Time
	code int // 0 without an answer
	body string
}

// load sends a request through Traefik every 20 ms until stop is closed.
func (l *routedLab) load(stop <-chan struct{}) (all []answer) {
	// The master makes a self-signed certificate for the host.
	c := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 100,
		TLSClientConfig: &tls.Config{ServerName: "web.lab.example", InsecureSkipVerify: true}}}
	defer c.CloseIdleConnections()
	var mu sync.Mutex
	var wg sync.WaitGroup
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-stop:
			wg.Wait()
			return all
		case <-tick.C:
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			a := answer{at: time.Now()}
			req, _ := http.NewRequest(http.MethodGet, fmt.Sprintf("https://127.0.0.1:%d/", l.web), nil)
			req.Host = "web.lab.example"
			if res, err := c.Do(req); err == nil {
				b, _ := io.ReadAll(res.Body)
				res.Body.Close()
				a.code, a.body = res.StatusCode, string(b)
			}
			mu.Lock()
			all = append(all, a)
			mu.Unlock()
		}()
	}
}

// TestRolloutBehindTraefikSmoke updates a workload with one replica behind an
// Ingress while requests arrive, and fails when any of them does. It needs
// Docker with the image of kt setup traefik.
//
// "lingers" is the control: when the old instance goes on serving until
// Traefik has the new route, no request may fail.
func TestRolloutBehindTraefikSmoke(t *testing.T) {
	if os.Getenv("KONTINER_TRAEFIK_SMOKE") != "1" {
		t.Skip("set KONTINER_TRAEFIK_SMOKE=1 (needs Docker) to roll out behind a real Traefik")
	}
	for name, c := range map[string]struct {
		labs   int
		linger time.Duration
	}{"stops": {4, 0}, "lingers": {2, 7 * time.Second}} {
		for i := range c.labs {
			t.Run(fmt.Sprintf("%s/%d", name, i), func(t *testing.T) {
				t.Parallel()
				l := newRoutedLab(t, c.linger)
				l.wait(l.deploy("0"))
				for n := 1; n <= 3; n++ {
					l.rollOut(n)
				}
			})
		}
	}
}

func (l *routedLab) rollOut(n int) {
	t := l.t
	old := l.ex.Instances()
	stop, done := make(chan struct{}), make(chan []answer)
	go func() { done <- l.load(stop) }()
	// Begin at any point between two polls of Traefik.
	time.Sleep(time.Second + rand.N(5*time.Second))
	began := time.Now()
	op := l.deploy(strconv.Itoa(n))
	l.wait(op)
	time.Sleep(time.Second)
	close(stop)
	all := <-done

	var before, failed int
	var first, last, routed time.Time
	codes := map[int]int{}
	for _, a := range all {
		if a.code == http.StatusOK {
			if a.body != old[0].InstanceID && (routed.IsZero() || a.at.Before(routed)) {
				routed = a.at
			}
			continue
		}
		codes[a.code]++
		if a.at.Before(began) {
			before++
		}
		failed++
		if first.IsZero() || a.at.Before(first) {
			first = a.at
		}
		if a.at.After(last) {
			last = a.at
		}
	}
	ms := func(at time.Time) int64 {
		if at.IsZero() {
			return -1
		}
		return at.Sub(began).Milliseconds()
	}
	l.ex.mu.Lock()
	var ready time.Time
	for _, at := range l.ex.ready {
		if at.After(ready) {
			ready = at
		}
	}
	stopped := l.ex.stops[old[0].InstanceID]
	l.ex.mu.Unlock()
	l.mu.Lock()
	var loads []int64
	for _, at := range l.loaded {
		if at.After(began) {
			loads = append(loads, ms(at))
		}
	}
	l.mu.Unlock()
	if before > 0 || routed.IsZero() {
		t.Fatalf("the lab does not work: %d requests failed before the rollout, new instance reached: %v", before, !routed.IsZero())
	}
	t.Logf("ms after the apply: new ready %d, old told to stop %d, Traefik loaded %v, new instance answers %d; %d of %d requests failed %v, from %d to %d",
		ms(ready), ms(stopped), loads, ms(routed), failed, len(all), codes, ms(first), ms(last))
	if failed > 0 {
		t.Errorf("rollout %d: %d requests failed", n, failed)
	}
}
