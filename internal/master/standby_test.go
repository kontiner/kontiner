package master

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/savana-id/kontiner/internal/cluster"
	"github.com/savana-id/kontiner/internal/deploy"
	"github.com/savana-id/kontiner/internal/volume"
)

func withStandby(tag, node string) string {
	return strings.Replace(stateful(tag, ""), "name: data}]}", "name: data, standby: "+node+"}]}", 1)
}

func (l *lab) reports(node string, vols ...string) {
	l.t.Helper()
	if _, err := l.m.ReportStatus(node, cluster.Report{AgentVersion: l.m.Version, At: l.now, Volumes: append([]string{}, vols...), Features: []string{cluster.FeatureStandby}}); err != nil {
		l.t.Fatal(err)
	}
}

func (l *lab) role(node string) string {
	l.t.Helper()
	ts, err := l.m.StandbyTasks(node, l.now)
	if err != nil || len(ts) > 1 {
		l.t.Fatal(ts, err)
	}
	if len(ts) == 0 {
		return ""
	}
	return ts[0].Role
}

func (l *lab) drops(node string) bool {
	l.t.Helper()
	d, err := l.m.StandbyDrop(node, []string{"data"}, l.now)
	if err != nil {
		l.t.Fatal(err)
	}
	return slices.Contains(d, "data")
}

func TestStandby(t *testing.T) {
	// a is the emptiest node, but it is to hold the copy.
	l := newLab(t, node("a", 8000), node("b", 4000), node("c", 1000))
	l.refused(withStandby("1", "nope"), `there is no node "nope"`)
	l.succeed(withStandby("1", "a"))
	if on := l.of("db", "pg")[0].Node; on == "a" {
		t.Fatal("the volume was placed on its standby node")
	}
	on := l.of("db", "pg")[0].Node
	other := map[string]string{"b": "c", "c": "b"}[on]
	l.refused(withStandby("1", on), "its standby must be another node")

	l.reports(on, "data")
	if l.role(on) != "" {
		t.Error("a task before the standby node can do it")
	}
	l.reports("a")
	l.reports(other)
	if l.role(on) != StandbySend || l.role("a") != StandbyReceive || l.role(other) != "" {
		t.Errorf("roles %q %q %q", l.role(on), l.role("a"), l.role(other))
	}

	status := func() StandbyStatus {
		t.Helper()
		nodes, _, err := l.m.nodeMap()
		if err != nil {
			t.Fatal(err)
		}
		st, err := l.m.standbyStatus(nodes, l.now)
		if err != nil {
			t.Fatal(err)
		}
		return st["data"]
	}
	if st := status(); !st.Late || st.Text(l.now) != "first copy to a is under way" {
		t.Errorf("%+v %q", st, st.Text(l.now))
	}
	if err := l.m.RecordStandby("data", "a", volume.StandbyCopy{Name: "one", TakenAt: l.now}, 5, nil, l.now); err != nil {
		t.Fatal(err)
	}
	if st := status(); st.Late || st.Text(l.now) != "copy on a, 0s old" {
		t.Errorf("%+v %q", st, st.Text(l.now))
	}
	l.succeed(withStandby("1", "a"))
	box, err := l.m.GetBoxStatus("db")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(box.Members, func(m deploy.Member) bool {
		return m.Name == "data" && strings.HasPrefix(m.Reason, "copy on a, ")
	}) {
		t.Errorf("members %+v", box.Members)
	}
	// A failure keeps what is known of the copy that is there.
	l.now = l.now.Add(6 * time.Minute)
	all := func() {
		t.Helper()
		l.reports("a")
		l.reports(on, "data")
		l.reports(other)
	}
	all()
	if err := l.m.RecordStandby("data", "a", volume.StandbyCopy{}, 0, errors.New("no space"), l.now); err != nil {
		t.Fatal(err)
	}
	if st := status(); !st.Late || !strings.HasPrefix(st.Text(l.now), "copy on a, 6m") || st.Reason != "no space" {
		t.Errorf("%+v %q", st, st.Text(l.now))
	}
	if l.drops("a") || l.drops(on) {
		t.Error("a copy in use may be dropped")
	}

	// Another standby node: the old copy stays until the new one is there.
	l.succeed(withStandby("1", other))
	all()
	if l.role(other) != StandbyReceive || l.role("a") != "" {
		t.Error("the new standby node was not taken")
	}
	if l.drops("a") {
		t.Error("the only copy may be dropped")
	}
	if err := l.m.RecordStandby("data", other, volume.StandbyCopy{Name: "two", TakenAt: l.now}, 5, nil, l.now); err != nil {
		t.Fatal(err)
	}
	if !l.drops("a") {
		t.Error("the old copy stays")
	}

	// Once the volume itself is on its standby node, no copy is of use.
	l.reports(on)
	l.reports(other, "data")
	if st := status(); l.role(other) != "" || !st.Late || st.Text(l.now) != "no copy on "+other+": the volume is on its standby node itself: name another node" {
		t.Errorf("volume on its standby node: %q %+v", l.role(other), st)
	}
	if !l.drops(other) || !l.drops(on) {
		t.Error("copies stay after the volume moved to its standby node")
	}
	if c, err := listJSON[standbyCopy](l.m.KV, standbyCopyPrefix); err != nil || len(c) != 0 {
		t.Errorf("records of removed copies: %v %v", c, err)
	}
	all()

	// Without a standby every copy goes, but not while the volume is not seen.
	l.succeed(stateful("1", ""))
	all()
	if l.role(on) != "" || !l.drops(other) || !l.drops(on) {
		t.Error("the standby was not removed")
	}
	l.now = l.now.Add(HeartbeatGrace + time.Second)
	if l.drops(other) {
		t.Error("a copy may be dropped while the volume's node is silent")
	}

	// A rollback to a revision whose standby node is gone goes through.
	if _, err := l.m.checkStandbys(mustParse(t, withStandby("1", "gone")), false); err != nil {
		t.Error(err)
	}
}
