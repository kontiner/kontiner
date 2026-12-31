package master

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/savana-id/kontiner/internal/cluster"
	"github.com/savana-id/kontiner/internal/volume"
)

func (l *lab) heard(node string, vols ...string) {
	l.t.Helper()
	if _, err := l.m.ReportStatus(node, cluster.Report{AgentVersion: l.m.Version, At: l.now, Volumes: append([]string{}, vols...),
		Features: []string{cluster.FeatureStandby, cluster.FeatureStandbyFailover}}); err != nil {
		l.t.Fatal(err)
	}
}

func (l *lab) copied(vol, node string) {
	l.t.Helper()
	if err := l.m.RecordStandby(vol, node, volume.StandbyCopy{Name: "c1", VolumeID: "v", Generation: 1, TakenAt: l.now}, 1, nil, l.now); err != nil {
		l.t.Fatal(err)
	}
}

func (l *lab) blocked(node, vol string) string {
	l.t.Helper()
	p, err := l.m.PlanFailover(node, l.now)
	if err != nil {
		l.t.Fatal(err)
	}
	for _, v := range p.Volumes {
		if v.Volume == vol {
			return p.Blocked + v.Blocked
		}
	}
	return p.Blocked + "not there"
}

func TestFailoverPlan(t *testing.T) {
	l := newLab(t, node("a", 1000), node("b", 4000))
	two := strings.Replace(withStandby("1", "a"), "standby: a}]}", "standby: a}, {kind: Volume, name: wal}]}", 1)
	two = strings.Replace(two, "volumes: [{name: data, mountPath: /data}]", "volumes: [{name: data, mountPath: /data}, {name: wal, mountPath: /wal}]", 1)
	l.succeed(two)
	expect := func(vol, want string) {
		t.Helper()
		if got := l.blocked("b", vol); (want == "") != (got == "") || !strings.Contains(got, want) {
			t.Errorf("%s: %q, want %q", vol, got, want)
		}
	}
	l.heard("b", "data", "wal")
	expect("data", "b reports to the master")
	l.now = l.now.Add(HeartbeatGrace + time.Second)
	l.heard("a")
	expect("data", "there is no copy on a")
	expect("wal", "no standby node")
	l.copied("data", "a")
	expect("data", "workload db/pg also needs volume wal")
	if _, err := l.m.FailoverNode("b", "power", "ops", l.now); !errors.Is(err, ErrFailover) {
		t.Errorf("err %v", err)
	}
	if n, _ := l.m.Nodes.Get("b"); n.Fenced {
		t.Error("fenced, although nothing can follow")
	}
	if err := l.m.setStandbys(map[string]standbyChoice{"wal": {node: "a"}}, "ops", l.now); err != nil {
		t.Fatal(err)
	}
	l.copied("wal", "a")
	expect("data", "")
	expect("wal", "")
	l.reports("a") // without the feature
	expect("data", "too old")
	l.heard("a")
	if _, err := l.m.Nodes.Cordon("a"); err != nil {
		t.Fatal(err)
	}
	expect("data", "takes no new instances")
}

// The master can stop between any two steps: doing it again goes on.
func TestFailoverInterrupted(t *testing.T) {
	l := newLab(t, node("a", 1000), node("b", 4000))
	l.succeed(withStandby("1", "a"))
	l.heard("b", "data")
	l.now = l.now.Add(HeartbeatGrace + time.Second)
	l.heard("a")
	l.copied("data", "a")

	// Only the first step was done.
	begin := func() {
		if err := l.m.updateStandby("data", func(s *standby) bool {
			s.Failover = &failover{From: "b", Epoch: 1, Generation: 2, At: l.now, Promoting: true}
			return true
		}); err != nil {
			t.Fatal(err)
		}
	}
	begin()
	if ts, err := l.m.StandbyTasks("a", l.now); err != nil || len(ts) != 0 {
		t.Errorf("tasks before the switch: %+v %v", ts, err)
	}
	if err := l.m.finishFailovers(l.now); err != nil {
		t.Fatal(err)
	}
	if r, _ := l.m.standbys(); r["data"].Failover == nil {
		t.Error("given up while it may be under way")
	}
	if err := l.m.finishFailovers(l.now.Add(2 * time.Minute)); err != nil {
		t.Fatal(err)
	}
	if r, _ := l.m.standbys(); r["data"].Failover != nil || r["data"].Node != "a" {
		t.Errorf("not given up: %+v", r["data"])
	}

	begin()
	if _, err := l.m.FailoverNode("b", "power", "ops", l.now); err != nil {
		t.Fatal(err)
	}
	ts, err := l.m.StandbyTasks("a", l.now)
	if err != nil || len(ts) != 1 || ts[0].Role != StandbyPromote || ts[0].Generation != 2 {
		t.Fatalf("tasks %+v %v", ts, err)
	}
	for _, n := range []string{"a", "b"} {
		if vs, err := l.m.NodeVolumeRequests(n); err != nil || len(vs) != 0 {
			t.Errorf("%s would create the volume empty: %v %v", n, vs, err)
		}
	}
	if err := l.m.RecordPromotion("data", "a", "no\nspace"); err != nil {
		t.Fatal(err)
	}
	vs, err := l.m.ListVolumes()
	if err != nil || !strings.Contains(vs[0].Standby.Reason, "which failed: no space") {
		t.Errorf("%+v %v", vs[0].Standby, err)
	}
	if len(l.of("db", "pg")) > 0 && l.of("db", "pg")[0].Node == "a" {
		t.Error("placed before the volume is there")
	}
	l.heard("a", "data")
	if err := l.m.finishFailovers(l.now); err != nil {
		t.Fatal(err)
	}
	if vs, err := l.m.NodeVolumeRequests("a"); err != nil || len(vs) != 1 {
		t.Errorf("request: %v %v", vs, err)
	}
	// Dropping the standby from the manifest forgets the node, not the failover.
	if err := l.m.setStandbys(map[string]standbyChoice{"data": {}}, "ops", l.now); err != nil {
		t.Fatal(err)
	}
	if r, _ := l.m.standbys(); r["data"].Failover == nil || r["data"].target("a") != "b" && r["data"].Node != "" {
		t.Errorf("%+v", r["data"])
	}
}
