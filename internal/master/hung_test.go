package master

import (
	"testing"
	"time"

	"github.com/savana-id/kontiner/internal/instance"
	"github.com/savana-id/kontiner/internal/operation"
)

// set reports a status of its own for an instance, as its worker would.
func (l *lab) set(a Assignment, phase instance.Phase, ready bool, reason string) {
	l.t.Helper()
	n, err := l.m.Nodes.Get(a.Node)
	if err != nil {
		l.t.Fatal(err)
	}
	rej, err := l.m.ReportInstances(a.Node, n.FenceEpoch, []InstanceStatus{{InstanceID: a.InstanceID, PlacementGeneration: a.PlacementGeneration,
		Phase: phase, Ready: ready, Reason: reason, IP: l.ip(a.Node, a.InstanceID), VolumesUnmounted: phase.Terminal()}}, l.now)
	if err != nil || len(rej) > 0 {
		l.t.Fatalf("report: %v %v", rej, err)
	}
}

// An instance that is not ready any more gets no traffic, keeps running, and
// gets traffic again once it is ready.
func TestUnreadyInstanceLeavesTraffic(t *testing.T) {
	l := newLab(t, node("a", 4000), node("b", 4000))
	if op := l.until(l.apply("1", 2).ID, nil); op.Phase != operation.Succeeded {
		t.Fatalf("apply: %s %s", op.Phase, op.Reason)
	}
	served := func() int {
		p, err := l.m.NetworkPlan("a")
		if err != nil {
			t.Fatal(err)
		}
		return len(p.Names["web.shop"])
	}
	a := l.of("shop", "web")[0]
	l.set(a, instance.PhaseRunning, false, "readiness check failed: HTTP 503")
	if n := served(); n != 1 {
		t.Errorf("%d addresses while one is not ready, want 1", n)
	}
	for i := 0; i < 5; i++ {
		l.now = l.now.Add(time.Minute)
		if err := l.m.Reconcile(l.now); err != nil {
			t.Fatal(err)
		}
	}
	if n, _ := l.repairs(); n != 0 || len(l.of("shop", "web")) != 2 {
		t.Errorf("%d repairs, %d instances, want 0 and 2", n, len(l.of("shop", "web")))
	}
	l.set(a, instance.PhaseReady, true, "")
	if n := served(); n != 2 {
		t.Errorf("%d addresses after it recovered, want 2", n)
	}
}
