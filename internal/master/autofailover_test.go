package master

import (
	"strings"
	"testing"
	"time"

	"github.com/savana-id/kontiner/internal/cluster"
	"github.com/savana-id/kontiner/internal/volume"
)

func automatic(doc string) string {
	return strings.ReplaceAll(doc, "standby: a}", "standby: a, failover: automatic}")
}

// guards is a report of a worker that can stop by itself.
func (l *lab) guards(node string, vols, guarded []string) {
	l.t.Helper()
	l.m.NoteContact(node)
	if _, err := l.m.ReportStatus(node, cluster.Report{AgentVersion: l.m.Version, At: l.now, Volumes: append([]string{}, vols...), Guarded: guarded,
		Features: []string{cluster.FeatureStandby, cluster.FeatureStandbyFailover, cluster.FeatureSelfStop}}); err != nil {
		l.t.Fatal(err)
	}
}

func (l *lab) holder(vol string) string {
	l.t.Helper()
	o, _, err := volume.LoadOwnership(l.m.KV, vol)
	if err != nil {
		l.t.Fatal(err)
	}
	return o.Owner
}

func (l *lab) auto() {
	l.t.Helper()
	if err := l.m.autoFailover(l.now); err != nil {
		l.t.Fatal(err)
	}
}

// autoLab has a volume on b that b guards.
func autoLab(t *testing.T) *lab {
	l := newLab(t, node("a", 1000), node("b", 4000))
	l.m.started, l.m.clock = l.now.Add(-time.Hour), func() time.Time { return l.now }
	l.succeed(automatic(withStandby("1", "a")))
	l.guards("a", nil, nil)
	l.guards("b", []string{"data"}, nil)
	if g, err := l.m.GuardTasks("b", l.now); err != nil || len(g) != 0 {
		t.Fatalf("guard without a copy: %+v %v", g, err)
	}
	l.copied("data", "a")
	g, err := l.m.GuardTasks("b", l.now)
	if err != nil || len(g) != 1 || g[0].Volume != "data" || g[0].Peer != "a" || !strings.HasSuffix(g[0].Addr, ".1:9435") {
		t.Fatalf("%+v %v", g, err)
	}
	if g, _ := l.m.GuardTasks("a", l.now); len(g) != 0 {
		t.Fatalf("the standby guards: %+v", g)
	}
	l.guards("b", []string{"data"}, []string{"data"})
	return l
}

func (l *lab) wait(d time.Duration, each func()) {
	for end := l.now.Add(d); l.now.Before(end); {
		l.now = l.now.Add(time.Second)
		each()
		l.auto()
	}
}

func TestAutoFailover(t *testing.T) {
	l := autoLab(t)
	stop := 10 * time.Second
	alive := func(refusing ...string) func() {
		return func() { l.guards("a", nil, nil); l.m.NoteRefusing("a", refusing, l.now) }
	}
	l.wait(HeartbeatGrace, alive("data"))
	if w := l.m.StandbyWatch("a"); len(w) != 0 {
		t.Fatalf("suspected too early: %v", w)
	}
	// While the standby node has contact with b, nothing happens.
	l.wait(5*time.Minute, alive())
	if w := l.m.StandbyWatch("a"); len(w) != 1 || l.holder("data") == "a" {
		t.Fatalf("watch %v, owner %s", w, l.holder("data"))
	}
	// The wait starts anew when the standby had contact again.
	l.wait(failoverWait(stop)-2*time.Second, alive("data"))
	l.wait(time.Second, alive())
	l.wait(failoverWait(stop)-time.Second, alive("data"))
	if l.holder("data") == "a" {
		t.Fatal("failed over too early")
	}
	// And when b is back for a moment.
	l.m.NoteContact("b")
	l.wait(failoverWait(stop)-time.Second, alive("data"))
	if l.holder("data") == "a" {
		t.Fatal("failed over although b was back")
	}
	l.wait(5*time.Second, alive("data"))
	if l.holder("data") != "a" {
		t.Fatalf("not failed over: %+v", l.m.suspects)
	}
	if n, _ := l.m.Nodes.Get("b"); n.Fenced {
		t.Error("b is fenced: it would need an operator")
	}
	if w := l.m.StandbyWatch("a"); len(w) != 1 {
		l.auto()
	}
	l.auto()
	if w := l.m.StandbyWatch("a"); len(w) != 0 {
		t.Errorf("still suspected: %v", w)
	}
}

// What was placed on the lost node before is gone, and what comes later is not:
// an instance can be moved back.
func TestAutoFailoverMoveBack(t *testing.T) {
	l := autoLab(t)
	was := l.of("db", "pg")[0]
	l.wait(HeartbeatGrace+failoverWait(10*time.Second)+5*time.Second, func() {
		l.guards("a", nil, nil)
		l.m.NoteRefusing("a", []string{"data"}, l.now)
	})
	recs, err := l.m.standbys()
	if err != nil || l.holder("data") != "a" {
		t.Fatalf("%q %v", l.holder("data"), err)
	}
	if gone, err := l.m.failedOver(was, recs); err != nil || !gone {
		t.Errorf("the old instance is not gone: %v", err)
	}
	next := was
	next.InstanceID = "db-pg-later"
	if gone, err := l.m.failedOver(next, recs); err != nil || gone {
		t.Errorf("a later instance on b is gone: %v", err)
	}
}

// Without the word of the node that it guards the volume, nothing fails over.
func TestAutoFailoverNeedsGuard(t *testing.T) {
	refuse := func(l *lab) func() {
		return func() { l.guards("a", nil, nil); l.m.NoteRefusing("a", []string{"data"}, l.now) }
	}
	for name, change := range map[string]func(l *lab){
		"not guarded": func(l *lab) { l.guards("b", []string{"data"}, nil) },
		"manual":      func(l *lab) { l.succeed(withStandby("1", "a")) },
		"fenced": func(l *lab) {
			if _, err := l.m.FenceNode("b", l.now, "ops"); err != nil {
				l.t.Fatal(err)
			}
		},
		"taken off the list": func(l *lab) {
			if _, err := l.m.Nodes.Cordon("a"); err != nil {
				l.t.Fatal(err)
			}
			if g, err := l.m.GuardTasks("b", l.now); err != nil || len(g) != 0 {
				l.t.Fatalf("%v %v", g, err)
			}
			if n, _ := l.m.Nodes.Get("b"); len(n.Guarded) != 0 {
				l.t.Fatal("the record still says guarded")
			}
			if _, err := l.m.Nodes.Uncordon("a"); err != nil {
				l.t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			l := autoLab(t)
			change(l)
			l.wait(5*time.Minute, refuse(l))
			if l.holder("data") == "a" {
				t.Fatal("failed over")
			}
		})
	}
}
