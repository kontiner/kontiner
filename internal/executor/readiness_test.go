package executor

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/savana-id/kontiner/internal/instance"
	"github.com/savana-id/kontiner/internal/manifest"
	"github.com/savana-id/kontiner/internal/master"
)

// A process that listens shortly after its start is Ready soon after, however
// long the probe interval is.
func TestReadinessProbesOftenAtFirst(t *testing.T) {
	h := newHarness(t)
	e := h.executor(&scriptImage{user: "app", script: "while :; do sleep 0.05; done\n"})
	e.cfg.ProbeInterval = time.Hour
	var probes atomic.Int32
	e.cfg.Probe = func(context.Context, int, instance.HTTPGet) error {
		if probes.Add(1) < 4 {
			return errors.New("connection refused")
		}
		return nil
	}
	a := assignment("web-a1", func(a *master.Assignment) {
		a.Spec.Readiness = &manifest.Probe{Path: "/", Port: 8080}
	})
	if err := e.Start(context.Background(), a); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "ready", func() bool { return status(e, "web-a1").Ready })
	if n := probes.Load(); n != 4 {
		t.Errorf("%d probes", n)
	}
}

// checks answers the probes of an instance by path.
type checks struct{ failing sync.Map }

func (c *checks) set(path string, fail bool) { c.failing.Store(path, fail) }

func (c *checks) probe(_ context.Context, _ int, get instance.HTTPGet) error {
	if f, _ := c.failing.Load(get.Path); f == true {
		return errors.New("HTTP 503")
	}
	return nil
}

func startChecked(t *testing.T, c *checks, script string, mod func(*master.Assignment)) (*harness, *Executor) {
	t.Helper()
	h := newHarness(t)
	e := h.executor(&scriptImage{user: "app", script: script})
	e.cfg.CheckInterval, e.cfg.Probe = 20*time.Millisecond, c.probe
	if err := e.Start(context.Background(), assignment("web-a1", mod)); err != nil {
		t.Fatal(err)
	}
	return h, e
}

const forever = "while :; do sleep 0.05; done\n"

// An instance that stops passing its readiness check is not ready until it
// passes again, and keeps running.
func TestReadinessIsCheckedAllTheTime(t *testing.T) {
	c := &checks{}
	h, e := startChecked(t, c, forever, func(a *master.Assignment) { a.Spec.Readiness = &manifest.Probe{Path: "/ready", Port: 8080} })
	waitPhase(t, e, "web-a1", instance.PhaseReady)
	c.set("/ready", true)
	if st := waitPhase(t, e, "web-a1", instance.PhaseRunning, instance.PhaseFailed); st.Phase != instance.PhaseRunning || st.Ready || !strings.Contains(st.Reason, "readiness check failed: HTTP 503") {
		t.Fatalf("while it fails: %+v", st)
	}
	time.Sleep(200 * time.Millisecond) // many more failures
	if st := status(e, "web-a1"); st.Phase != instance.PhaseRunning {
		t.Fatalf("after more failures: %+v", st)
	}
	c.set("/ready", false)
	if st := waitPhase(t, e, "web-a1", instance.PhaseReady); !st.Ready || st.Reason != "" {
		t.Errorf("after it passes: %+v", st)
	}
	if l := h.logs("web-a1"); !strings.Contains(l, "not ready: 3 readiness checks in a row failed") {
		t.Errorf("log:\n%s", l)
	}
}

// One or two failures in a row change nothing.
func TestReadinessToleratesShortFailures(t *testing.T) {
	h := newHarness(t)
	e := h.executor(&scriptImage{user: "app", script: forever})
	e.cfg.CheckInterval = 10 * time.Millisecond
	var n atomic.Int32
	e.cfg.Probe = func(context.Context, int, instance.HTTPGet) error {
		if n.Add(1)%3 != 1 { // passes, fails twice, passes, ...
			return errors.New("timeout")
		}
		return nil
	}
	if err := e.Start(context.Background(), assignment("web-a1", func(a *master.Assignment) {
		a.Spec.Readiness = &manifest.Probe{Path: "/", Port: 8080}
	})); err != nil {
		t.Fatal(err)
	}
	waitPhase(t, e, "web-a1", instance.PhaseReady)
	for start := n.Load(); n.Load() < start+15; time.Sleep(time.Millisecond) {
		if st := status(e, "web-a1"); !st.Ready {
			t.Fatalf("%+v", st)
		}
	}
}

// An instance that fails its liveness check is ended, also when it ignores
// SIGTERM, and is then Failed so that the master replaces it.
func TestLivenessEndsAHungInstance(t *testing.T) {
	c := &checks{}
	h, e := startChecked(t, c, "trap '' TERM\n"+forever, func(a *master.Assignment) {
		a.Spec.Readiness, a.Spec.Liveness = &manifest.Probe{Path: "/ready", Port: 8080}, &manifest.Probe{Path: "/live", Port: 8080}
	})
	waitPhase(t, e, "web-a1", instance.PhaseReady)
	c.set("/live", true)
	st := waitPhase(t, e, "web-a1", instance.PhaseFailed)
	if st.Ready || !st.VolumesUnmounted || !strings.Contains(st.Reason, "6 liveness checks in a row failed: HTTP 503") {
		t.Errorf("%+v", st)
	}
	if l := h.logs("web-a1"); !strings.Contains(l, "SIGKILL") {
		t.Errorf("log:\n%s", l)
	}
}

// Without a readiness check, a start of any length is not a failure.
func TestLivenessWaitsForTheStart(t *testing.T) {
	c := &checks{}
	c.set("/live", true)
	_, e := startChecked(t, c, forever, func(a *master.Assignment) { a.Spec.Liveness = &manifest.Probe{Path: "/live", Port: 8080} })
	waitPhase(t, e, "web-a1", instance.PhaseReady)
	time.Sleep(300 * time.Millisecond)
	if st := status(e, "web-a1"); st.Phase != instance.PhaseReady {
		t.Fatalf("while it starts: %+v", st)
	}
	c.set("/live", false)
	time.Sleep(100 * time.Millisecond)
	c.set("/live", true)
	waitPhase(t, e, "web-a1", instance.PhaseFailed)
}

// Stopping an instance is not a failure, whatever its checks say.
func TestStopWhileChecksFail(t *testing.T) {
	c := &checks{}
	_, e := startChecked(t, c, forever, func(a *master.Assignment) {
		a.Spec.Readiness, a.Spec.Liveness = &manifest.Probe{Path: "/x", Port: 8080}, &manifest.Probe{Path: "/x", Port: 8080}
	})
	waitPhase(t, e, "web-a1", instance.PhaseReady)
	c.set("/x", true)
	if err := e.Stop(context.Background(), "web-a1"); err != nil {
		t.Fatal(err)
	}
	if st := waitPhase(t, e, "web-a1", instance.PhaseStopped, instance.PhaseFailed); st.Phase != instance.PhaseStopped {
		t.Errorf("%+v", st)
	}
}
