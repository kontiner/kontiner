package agent

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/savana-id/kontiner/internal/ca"
	"github.com/savana-id/kontiner/internal/cluster"
	"github.com/savana-id/kontiner/internal/instance"
	"github.com/savana-id/kontiner/internal/master"
	"github.com/savana-id/kontiner/internal/volume"
)

type fakeDog struct {
	armed bool
	pets  int
	err   error
}

func (d *fakeDog) Arm() error {
	if d.err == nil {
		d.armed = true
	}
	return d.err
}
func (d *fakeDog) Pet()    { d.pets++ }
func (d *fakeDog) Disarm() { d.armed = false }

type stopExec struct {
	Executor
	phase map[string]instance.Phase
	stuck bool
	stops int
}

func (e *stopExec) Instances() (out []ExecStatus) {
	for id, p := range e.phase {
		out = append(out, ExecStatus{InstanceID: id, Phase: p})
	}
	return out
}

func (e *stopExec) Stop(_ context.Context, id string) error {
	e.stops++
	if !e.stuck {
		e.phase[id] = instance.PhaseStopped
	}
	return nil
}

type guardLab struct {
	t         *testing.T
	now       atomic.Int64 // a time.Duration
	a, b      *Guard       // b is the standby node
	dog       *fakeDog
	ex        *stopExec
	connected atomic.Bool
}

func newGuardLab(t *testing.T) *guardLab {
	l := &guardLab{t: t, dog: &fakeDog{},
		ex: &stopExec{phase: map[string]instance.Phase{"db-1": instance.PhaseReady, "web-1": instance.PhaseReady}}}
	l.now.Store(int64(time.Hour))
	l.connected.Store(true)
	c, err := ca.Generate("test")
	if err != nil {
		t.Fatal(err)
	}
	clock := l.clock
	l.a = &Guard{Exec: l.ex, Store: volume.NewStore(t.TempDir(), volume.DirSubvolumer{}), Dog: l.dog, TLS: guardTLS(t, c, "a", ca.RoleWorker), Now: clock}
	l.b = &Guard{Exec: &stopExec{}, Store: volume.NewStore(t.TempDir(), volume.DirSubvolumer{}), Dog: &fakeDog{}, TLS: guardTLS(t, c, "b", ca.RoleWorker), Now: clock}
	if _, err := l.a.Store.CreateUnprepared(context.Background(), "data", "a"); err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = l.b.Serve(ctx, ln) }()
	l.a.Dial = func(ctx context.Context, _ string) (net.Conn, error) {
		if !l.connected.Load() {
			return nil, errors.New("cut off")
		}
		return (&net.Dialer{}).DialContext(ctx, "tcp4", ln.Addr().String())
	}
	l.b.Update(nil, nil, nil, nil)
	l.a.Heard(l.clock())
	l.a.Update([]master.GuardTask{{Volume: "data", Peer: "b", Addr: "x:1"}}, []master.Assignment{
		{Assignment: cluster.Assignment{InstanceID: "db-1", Volumes: []string{"data"}}},
		{Assignment: cluster.Assignment{InstanceID: "web-1"}},
	}, nil, nil)
	return l
}

func guardTLS(t *testing.T, c *ca.CA, name, role string) *tls.Config {
	t.Helper()
	cert, key, err := c.IssueClient(name, role)
	if err != nil {
		t.Fatal(err)
	}
	pair, err := tls.X509KeyPair(cert, key)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(c.CertPEM())
	return &tls.Config{Certificates: []tls.Certificate{pair}, RootCAs: roots, MinVersion: tls.VersionTLS13}
}

func (l *guardLab) clock() time.Duration { return time.Duration(l.now.Load()) }

func (l *guardLab) pass(d time.Duration) {
	for end := l.clock() + d; l.clock() < end; {
		now := time.Duration(l.now.Add(int64(time.Second)))
		l.a.mu.Lock()
		asks := now-l.a.master > guardAskAfter && now-l.a.asked >= guardAskEvery && l.connected.Load()
		l.a.mu.Unlock()
		l.a.tick(context.Background())
		for end := time.Now().Add(5 * time.Second); asks && time.Now().Before(end); time.Sleep(time.Millisecond) {
			l.a.mu.Lock()
			t := l.a.tasks["data"]
			got := t.granted == now || t.refused == now
			l.a.mu.Unlock()
			if got {
				break
			}
		}
	}
}

func (l *guardLab) runs() bool { return l.ex.phase["db-1"] == instance.PhaseReady }

func TestGuard(t *testing.T) {
	t.Run("the master alone is gone", func(t *testing.T) {
		l := newGuardLab(t)
		l.pass(10 * time.Minute)
		if !l.runs() || !l.dog.armed || l.dog.pets < 500 {
			t.Errorf("%v %+v", l.ex.phase, l.dog)
		}
		if vols, _, _ := l.a.Report(); len(vols) != 1 {
			t.Errorf("reports %v", vols)
		}
	})
	t.Run("cut off from both", func(t *testing.T) {
		l := newGuardLab(t)
		l.connected.Store(false)
		l.pass(master.LeaseTime)
		if !l.runs() {
			t.Fatal("stopped too early")
		}
		l.pass(time.Second)
		if l.runs() || l.ex.phase["web-1"] != instance.PhaseReady {
			t.Fatalf("%v", l.ex.phase)
		}
	})
	t.Run("the standby takes over", func(t *testing.T) {
		l := newGuardLab(t)
		l.pass(time.Minute)
		l.b.Update(nil, nil, []string{"data"}, nil)
		if _, _, refusing := l.b.Report(); len(refusing) != 0 {
			t.Fatalf("refuses right after a contact: %v", refusing)
		}
		l.pass(time.Minute)
		if !l.runs() {
			t.Fatal("stopped, although the standby has contact")
		}
		l.connected.Store(false)
		l.pass(master.LeaseTime + 3*time.Second)
		if _, _, refusing := l.b.Report(); len(refusing) != 1 {
			t.Fatal("does not refuse")
		}
		// Contact now does not help any more, until the master answers.
		l.connected.Store(true)
		l.ex.phase["db-1"] = instance.PhaseReady
		l.pass(4 * time.Second)
		if l.runs() {
			t.Fatal("goes on after a refusal")
		}
		l.ex.phase["db-1"] = instance.PhaseReady
		l.a.Heard(l.clock() + 1)
		l.pass(2 * time.Second)
		if !l.runs() {
			t.Fatal("stopped although the master answers")
		}
	})
	t.Run("an operator failed it over", func(t *testing.T) {
		l := newGuardLab(t)
		l.b.Update(nil, nil, nil, []master.StandbyTask{{Volume: "data", Role: master.StandbyPromote}})
		l.pass(guardAskAfter + 3*time.Second)
		if l.runs() {
			t.Fatal("still runs")
		}
	})
	t.Run("the standby does not know yet", func(t *testing.T) {
		l := newGuardLab(t)
		l.b.listed = false
		if _, ok := l.b.answer(aliveRequest{Volumes: map[string]uint64{"data": 1}}); ok {
			t.Fatal("answered before it heard the master")
		}
	})
	t.Run("an instance does not stop", func(t *testing.T) {
		l := newGuardLab(t)
		l.connected.Store(false)
		l.ex.stuck = true
		l.pass(master.LeaseTime + 10*time.Second + master.KillMargin + time.Second)
		pets := l.dog.pets
		l.pass(5 * time.Second)
		if l.dog.pets > pets+1 {
			t.Errorf("the watchdog is still held off: %d, %d", pets, l.dog.pets)
		}
	})
	t.Run("no watchdog", func(t *testing.T) {
		l := newGuardLab(t)
		l.a.Update(nil, nil, nil, nil)
		if l.dog.armed {
			t.Fatal("armed with nothing to guard")
		}
		l.dog.err = errors.New("none here")
		l.a.Update([]master.GuardTask{{Volume: "data", Peer: "b"}}, nil, nil, nil)
		if vols, why, _ := l.a.Report(); len(vols) != 0 || why != "none here" {
			t.Errorf("%v %q", vols, why)
		}
	})
	t.Run("the agent ends", func(t *testing.T) {
		l := newGuardLab(t)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		l.a.Run(ctx)
		if l.runs() || l.dog.armed {
			t.Errorf("%v %+v", l.ex.phase, l.dog)
		}
	})
}

// Only a worker of the cluster is asked, and only the one that is meant.
func TestGuardIdentity(t *testing.T) {
	c, _ := ca.Generate("test")
	other, _ := ca.Generate("test")
	for _, tc := range []struct {
		ca         *ca.CA
		name, role string
		want       string
	}{
		{c, "b", ca.RoleWorker, ""},
		{c, "x", ca.RoleWorker, "not of worker"},
		{c, "b", ca.RoleOperator, "not of worker"},
		{other, "b", ca.RoleWorker, "certificate"},
	} {
		mine := guardTLS(t, c, "a", ca.RoleWorker)
		b := &Guard{Exec: &stopExec{}, Store: volume.NewStore(t.TempDir(), volume.DirSubvolumer{}), TLS: guardTLS(t, tc.ca, tc.name, tc.role), listed: true}
		b.TLS.RootCAs = mine.RootCAs
		ln, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		go func() { _ = b.Serve(ctx, ln) }()
		a := &Guard{TLS: mine, Dial: func(ctx context.Context, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp4", ln.Addr().String())
		}}
		_, err = a.askPeer(context.Background(), "b", "b:1", map[string]uint64{"data": 1})
		if (err == nil) != (tc.want == "") || err != nil && !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s/%s: %v, want %q", tc.name, tc.role, err, tc.want)
		}
		cancel()
	}
}
