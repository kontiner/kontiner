package agent

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	"github.com/savana-id/kontiner/internal/ca"
	"github.com/savana-id/kontiner/internal/master"
	"github.com/savana-id/kontiner/internal/volume"
)

// Watchdog restarts the host unless Pet is called in time.
type Watchdog interface {
	Arm() error // again: nothing
	Pet()
	Disarm()
}

const (
	// guardTick is how often a Guard looks, and pets the watchdog.
	guardTick = time.Second
	// guardAskAfter is how long the master may be silent before the standby
	// nodes are asked, and guardAskEvery the time between two questions.
	guardAskAfter = 5 * time.Second
	guardAskEvery = 3 * time.Second
	// maxGuardInterval is the longest sync interval that keeps the master's
	// answers well within master.LeaseTime.
	maxGuardInterval = 5 * time.Second
)

// Guard stops the instances of volumes that fail over by themselves when it has
// had no answer for master.LeaseTime, neither from the master nor from the
// volume's standby node (master/autofailover.go says why). It also answers other
// workers for the volumes that this one is the standby of.
//
// It runs beside the Syncer, so that a sync that hangs does not hold it up.
// While it guards anything, the watchdog restarts the host if it hangs itself,
// or if an instance does not stop.
type Guard struct {
	Exec  Executor
	Store volume.Store
	Dog   Watchdog
	TLS   *tls.Config // the worker's identity and the cluster CA
	Dial  func(ctx context.Context, addr string) (net.Conn, error)
	Log   io.Writer
	Now   func() time.Duration // since some moment; default: since boot
	// Ending is called again and again while the agent waits for instances
	// to stop before it ends itself.
	Ending func()

	mu       sync.Mutex
	master   time.Duration            // when a request was sent that the master answered
	tasks    map[string]*guarded      // by volume
	insts    map[string]guardInstance // all with volumes, by ID
	armed    bool
	problem  string
	asked    time.Duration
	stopping map[string]time.Duration // since when, by instance

	// As a standby node.
	listed   bool                     // the master was heard since the start
	watch    map[string]bool          // the master suspects their node
	promoted map[string]bool          // this node takes them over
	granted  map[string]time.Duration // when it last said yes, by volume
}

type guarded struct {
	master.GuardTask
	granted time.Duration // when a request was sent that the standby granted
	refused time.Duration // when one was sent that it refused; 0: none
}

type guardInstance struct {
	volumes []string
	stop    time.Duration
}

// sinceBoot goes on while the host is suspended, unlike Go's monotonic clock.
func sinceBoot() time.Duration {
	var ts unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_BOOTTIME, &ts); err != nil {
		panic(err) // Linux has it
	}
	return time.Duration(ts.Nano())
}

func (g *Guard) now() time.Duration {
	if g.Now != nil {
		return g.Now()
	}
	return sinceBoot()
}

func (g *Guard) logf(format string, args ...any) {
	if g.Log != nil {
		fmt.Fprintf(g.Log, "worker: guard: "+format+"\n", args...)
	}
}

// Clock is the time to pass to Heard.
func (g *Guard) Clock() time.Duration {
	if g == nil {
		return 0
	}
	return g.now()
}

// Heard says that the master answered a request that was sent at the given
// time.
func (g *Guard) Heard(sent time.Duration) {
	if g == nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.master = max(g.master, sent)
}

// Update takes over what the master lists. It comes before the instances are
// started.
func (g *Guard) Update(tasks []master.GuardTask, items []master.Assignment, watch []string, standby []master.StandbyTask) {
	if g == nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.listed = true
	g.watch, g.promoted = map[string]bool{}, map[string]bool{}
	for _, v := range watch {
		g.watch[v] = true
	}
	for _, t := range standby {
		if t.Role == master.StandbyPromote {
			g.promoted[t.Volume] = true
		}
	}
	g.insts = map[string]guardInstance{}
	for _, a := range items {
		if len(a.Volumes) > 0 {
			g.insts[a.InstanceID] = guardInstance{a.Volumes, a.Spec.StopTime()}
		}
	}
	old := g.tasks
	g.tasks = map[string]*guarded{}
	for _, t := range tasks {
		n := &guarded{GuardTask: t}
		if o := old[t.Volume]; o != nil && o.GuardTask == t {
			n.granted, n.refused = o.granted, o.refused
		}
		g.tasks[t.Volume] = n
	}
	switch {
	case len(tasks) == 0:
		if g.armed {
			g.Dog.Disarm()
			g.armed = false
			g.logf("nothing to guard any more")
		}
		g.problem = ""
	case !g.armed:
		if err := g.Dog.Arm(); err != nil {
			if g.problem != err.Error() {
				g.logf("no automatic failover: %v", err)
			}
			g.problem = err.Error()
			return
		}
		g.armed, g.problem = true, ""
		g.logf("watching %d volume(s): without contact for %s their instances stop, and if this agent hangs, the host restarts", len(tasks), master.LeaseTime)
	}
}

// Report is for the next status report.
func (g *Guard) Report() (volumes []string, problem string, refusing []string) {
	if g == nil {
		return nil, "", nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.armed {
		for v := range g.tasks {
			volumes = append(volumes, v)
		}
		slices.Sort(volumes)
	}
	now := g.now()
	for v := range g.watch {
		if g.refuses(v, now) {
			refusing = append(refusing, v)
		}
	}
	slices.Sort(refusing)
	return volumes, g.problem, refusing
}

// refuses reports whether the volume's node gets no more answers (mu held): the
// master suspects it, and this node had no contact with it either.
func (g *Guard) refuses(v string, now time.Duration) bool {
	at, ok := g.granted[v]
	return g.promoted[v] || g.watch[v] && (!ok || now-at >= master.LeaseTime)
}

// Run watches until ctx ends. Then it stops what it guards, since nobody would
// stop it later, and leaves the watchdog.
func (g *Guard) Run(ctx context.Context) {
	t := time.NewTicker(guardTick)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			g.close()
			return
		case <-t.C:
			g.tick(ctx)
		}
	}
}

func (g *Guard) tick(ctx context.Context) {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.now()
	if len(g.tasks) > 0 && now-g.master > guardAskAfter && now-g.asked >= guardAskEvery {
		g.asked = now
		g.ask(ctx, now)
	}
	expired := map[string]string{}
	for v, t := range g.tasks {
		switch last := max(g.master, t.granted); {
		case t.refused > last: // the master answered since: it knows better
			expired[v] = t.Peer + " takes it over"
		case now-last > master.LeaseTime:
			expired[v] = fmt.Sprintf("neither the master nor %s answered for %s", t.Peer, (now - last).Round(time.Second))
		}
	}
	if g.stopAll(ctx, expired, now) && g.armed {
		g.Dog.Pet()
	}
}

// stopAll stops the instances of the volumes (mu held). It returns false once
// one of them takes longer than it may.
func (g *Guard) stopAll(ctx context.Context, volumes map[string]string, now time.Duration) bool {
	inTime := true
	was := g.stopping
	g.stopping = map[string]time.Duration{}
	for _, st := range g.Exec.Instances() {
		in, ok := g.insts[st.InstanceID]
		if !ok || st.Phase.Terminal() {
			continue
		}
		i := slices.IndexFunc(in.volumes, func(v string) bool { return volumes[v] != "" })
		if i < 0 {
			continue
		}
		since, again := was[st.InstanceID]
		if !again {
			since = now
			g.logf("stopping %s: volume %s: %s", st.InstanceID, in.volumes[i], volumes[in.volumes[i]])
		}
		g.stopping[st.InstanceID] = since
		if err := g.Exec.Stop(ctx, st.InstanceID); err != nil && !again {
			g.logf("stop %s: %v", st.InstanceID, err)
		}
		if now-since > in.stop+master.KillMargin {
			g.logf("%s does not stop: the watchdog restarts this host", st.InstanceID)
			inTime = false
		}
	}
	return inTime
}

func (g *Guard) close() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.armed {
		return
	}
	all := map[string]string{}
	for v := range g.tasks {
		all[v] = "this agent ends"
	}
	for g.stopAll(context.Background(), all, g.now()) {
		if len(g.stopping) == 0 {
			g.Dog.Disarm()
			g.armed = false
			return
		}
		g.Dog.Pet()
		if g.Ending != nil {
			g.Ending()
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// aliveRequest asks a standby node whether the volumes' instances may go on.
type aliveRequest struct {
	Volumes map[string]uint64 `json:"volumes"` // the generation of each
}

type aliveAnswer struct {
	Granted []string `json:"granted"`
	Refused []string `json:"refused"`
}

// ask sends the questions, and takes the answers in when they come (mu held).
func (g *Guard) ask(ctx context.Context, now time.Duration) {
	type peer struct{ node, addr string }
	by := map[peer]map[string]uint64{}
	for v, t := range g.tasks {
		meta, err := g.Store.Get(v)
		if err != nil {
			continue
		}
		p := peer{t.Peer, t.Addr}
		if by[p] == nil {
			by[p] = map[string]uint64{}
		}
		by[p][v] = meta.Generation
	}
	for p, vols := range by {
		go func() {
			ctx, cancel := context.WithTimeout(ctx, guardAskEvery)
			defer cancel()
			ans, err := g.askPeer(ctx, p.node, p.addr, vols)
			if err != nil {
				return // the lease runs out if this goes on
			}
			g.mu.Lock()
			defer g.mu.Unlock()
			for v := range vols {
				t := g.tasks[v]
				if t == nil || t.Peer != p.node {
					continue
				}
				if slices.Contains(ans.Granted, v) {
					t.granted = max(t.granted, now)
				}
				if slices.Contains(ans.Refused, v) {
					t.refused = max(t.refused, now)
				}
			}
		}()
	}
}

func (g *Guard) askPeer(ctx context.Context, node, addr string, vols map[string]uint64) (ans aliveAnswer, err error) {
	raw, err := json.Marshal(aliveRequest{vols})
	if err != nil {
		return ans, err
	}
	hc := &http.Client{Transport: &http.Transport{DisableKeepAlives: true, DialTLSContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		c, err := g.Dial(ctx, addr)
		if err != nil {
			return nil, err
		}
		cfg := g.TLS.Clone()
		// A worker's certificate names the node and no address, and is for
		// clients, so it is checked here.
		cfg.InsecureSkipVerify = true
		cfg.VerifyConnection = func(cs tls.ConnectionState) error { return verifyWorker(cs, g.TLS.RootCAs, node) }
		tc := tls.Client(c, cfg)
		if err := tc.HandshakeContext(ctx); err != nil {
			c.Close()
			return nil, err
		}
		return tc, nil
	}}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+addr+"/alive", bytes.NewReader(raw))
	if err != nil {
		return ans, err
	}
	resp, err := hc.Do(req)
	if err != nil {
		return ans, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return ans, fmt.Errorf("%s: %s", node, resp.Status)
	}
	return ans, json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&ans)
}

// verifyWorker accepts the certificate of a worker of this cluster; of the
// given node, unless that is empty.
func verifyWorker(cs tls.ConnectionState, roots *x509.CertPool, node string) error {
	if len(cs.PeerCertificates) == 0 {
		return errors.New("no certificate")
	}
	leaf, mid := cs.PeerCertificates[0], x509.NewCertPool()
	for _, c := range cs.PeerCertificates[1:] {
		mid.AddCert(c)
	}
	if _, err := leaf.Verify(x509.VerifyOptions{Roots: roots, Intermediates: mid, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}); err != nil {
		return err
	}
	if ca.RoleOf(leaf) != ca.RoleWorker || node != "" && leaf.Subject.CommonName != node {
		return fmt.Errorf("the certificate is of %q (%s), not of worker %q", leaf.Subject.CommonName, ca.RoleOf(leaf), node)
	}
	return nil
}

// Serve answers other workers on ln until ctx ends.
func (g *Guard) Serve(ctx context.Context, ln net.Listener) error {
	cfg := g.TLS.Clone()
	cfg.ClientAuth = tls.RequireAnyClientCert
	cfg.VerifyConnection = func(cs tls.ConnectionState) error { return verifyWorker(cs, g.TLS.RootCAs, "") }
	mux := http.NewServeMux()
	mux.HandleFunc("POST /alive", func(w http.ResponseWriter, r *http.Request) {
		var req aliveRequest
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		ans, ok := g.answer(req)
		if !ok {
			http.Error(w, "the master was not heard yet", http.StatusServiceUnavailable)
			return
		}
		_ = json.NewEncoder(w).Encode(ans)
	})
	srv := &http.Server{Handler: mux, ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second}
	stop := context.AfterFunc(ctx, func() { _ = srv.Close() })
	defer stop()
	if err := srv.Serve(tls.NewListener(ln, cfg)); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// ServeOn runs Serve on addr, and tries again: the address is there only once
// the network is set up.
func (g *Guard) ServeOn(ctx context.Context, addr string) {
	for last := ""; ; {
		ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", addr)
		if err == nil {
			last = ""
			err = g.Serve(ctx, ln)
		}
		if ctx.Err() != nil {
			return
		}
		if err != nil && err.Error() != last && !strings.Contains(err.Error(), "cannot assign requested address") {
			last = err.Error()
			g.logf("answering other workers: %v", err)
		}
		if !pause(ctx, 2*time.Second) {
			return
		}
	}
}

// answer is no answer (false) before the master was heard: this node may have
// refused before it started.
func (g *Guard) answer(req aliveRequest) (aliveAnswer, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.listed {
		return aliveAnswer{}, false
	}
	if g.granted == nil {
		g.granted = map[string]time.Duration{}
	}
	now := g.now()
	ans := aliveAnswer{Granted: []string{}, Refused: []string{}}
	for v, gen := range req.Volumes {
		mine, err := g.Store.Get(v)
		if g.refuses(v, now) || err == nil && mine.PendingMove == "" && mine.Generation > gen {
			ans.Refused = append(ans.Refused, v)
			continue
		}
		g.granted[v] = now
		ans.Granted = append(ans.Granted, v)
	}
	return ans, true
}
