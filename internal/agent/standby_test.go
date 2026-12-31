package agent

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/savana-id/kontiner/internal/cluster"
	"github.com/savana-id/kontiner/internal/manifest"
	"github.com/savana-id/kontiner/internal/master"
	"github.com/savana-id/kontiner/internal/volume"
)

func (l *moveLab) standby(node string) {
	l.t.Helper()
	doc := db("data")
	if node != "" {
		doc = strings.Replace(doc, "name: data}", "name: data, standby: "+node+"}", 1)
	}
	b, err := manifest.Parse(strings.NewReader(doc))
	if err != nil {
		l.t.Fatal(err)
	}
	if _, err := l.m.ApplyBox(b, "", "test"); err != nil {
		l.t.Fatal(err)
	}
}

func (l *moveLab) eventually(what string, ok func() bool) {
	l.t.Helper()
	for end := time.Now().Add(12 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		l.turn()
		if ok() {
			return
		}
	}
	ops, _ := l.m.Operations.List()
	for _, op := range ops {
		l.t.Logf("%s %s by %s: %s %s", op.Type, op.ID, op.Caller, op.Phase, op.Reason)
	}
	as, _ := l.m.ListInstances()
	l.t.Fatalf("not %s\n%+v\na: %s\nb: %s", what, as, l.a.log, l.b.log)
}

func (l *moveLab) status() master.StandbyStatus {
	l.t.Helper()
	vs, err := l.m.ListVolumes()
	if err != nil || len(vs) != 1 || vs[0].Standby == nil {
		l.t.Fatalf("%+v %v", vs, err)
	}
	return *vs[0].Standby
}

func newStandbyLab(t *testing.T) *moveLab {
	l := newMoveLab(t, "data")
	for _, n := range []*moveNode{l.a, l.b} {
		sv := volume.BtrfsSubvolumer{Binary: filepath.Join(n.bin, "btrfs")}
		n.s.Standby = &Standby{Store: n.store, Snap: volume.BtrfsSnapshotter{BtrfsSubvolumer: sv}, Node: n.name,
			Stream: volume.BtrfsStream{Binary: sv.Binary}, API: n.s.API.(StandbyAPI), Log: n.log}
	}
	return l
}

func (l *moveLab) runsOn(n *moveNode) func() bool {
	return func() bool {
		ins, err := l.m.ListInstances()
		return err == nil && len(ins) == 1 && ins[0].Node == n.name && ins[0].Ready && n.ex.running() == 1
	}
}

// The active node is lost, and comes back later as the standby.
func TestFailover(t *testing.T) {
	l := newStandbyLab(t)
	l.standby("b")
	l.eventually("copied", func() bool { return !l.status().Late })

	if _, err := l.m.FailoverNode("a", "power", "ops", time.Now()); !errors.Is(err, master.ErrFailover) || !strings.Contains(err.Error(), "reports to the master") {
		t.Fatalf("failover of a live node: %v", err)
	}
	a := "a"
	l.down.Store(&a)
	if _, err := l.m.FenceNode("a", time.Now(), "ops"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(l.a.store.Path("data"), "data"), []byte("lost"), 0o640); err != nil {
		t.Fatal(err)
	}
	l.a.ex.w.drop("data", l.inst) // the power goes off
	if _, err := l.m.FailoverNode("a", "hope", "ops", time.Now()); !errors.Is(err, master.ErrFailover) {
		t.Fatalf("without a method: %v", err)
	}
	p, err := l.m.FailoverNode("a", "power", "ops", time.Now())
	if err != nil || len(p.Volumes) != 1 || p.Volumes[0].To != "b" || p.Volumes[0].Blocked != "" {
		t.Fatalf("%+v %v", p, err)
	}
	l.eventually("on b", l.runsOn(l.b))
	if st := l.status(); st.Node != "a" || !st.Late || !strings.Contains(st.Reason, "a is fenced") {
		t.Errorf("standby after the failover: %+v", st)
	}

	// The manifest still names b, and applying it again changes nothing.
	l.standby("b")
	l.eventually("still on b", l.runsOn(l.b))

	l.down.Store(nil)
	l.eventually("stopped on a", func() bool { return l.a.ex.running() == 0 })
	if !l.a.store.Exists("data") {
		t.Error("a deleted its volume while it was fenced")
	}
	n, err := l.m.Nodes.Get("a")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.m.UnfenceNode("a", cluster.StopEvidence{Method: "stop", StoppedInstances: n.FenceInfo.Instances, UnmountedVolumes: n.FenceInfo.Volumes}, "ops"); err != nil {
		t.Fatal(err)
	}
	l.eventually("the standby", func() bool { st := l.status(); return st.Node == "a" && !st.Late && st.Reason == "" })
	if strings.Contains(l.b.log.String(), "the whole volume was copied") {
		t.Errorf("a got everything again\nb: %s", l.b.log)
	}
	l.check(l.b, l.a, 2, "data") // a's last write is gone
	l.standby("")
	for _, n := range []*moveNode{l.a, l.b} {
		l.eventually("stopped on "+n.name, func() bool {
			n.s.Standby.mu.Lock()
			defer n.s.Standby.mu.Unlock()
			return len(n.s.Standby.jobs) == 0
		})
	}
}

// The copy goes through the real API, with a fake btrfs tool.
func TestStandbyCopies(t *testing.T) {
	l := newStandbyLab(t)
	holds := func(want []byte) func() bool {
		return func() bool {
			cs, err := l.b.store.StandbyCopies("data")
			if err != nil || len(cs) != 1 {
				return false
			}
			got, _ := os.ReadFile(filepath.Join(filepath.Dir(filepath.Dir(l.b.store.Path("data"))), ".standby", "data", cs[0].Name, "data"))
			return bytes.Equal(got, want)
		}
	}
	first := bytes.Repeat([]byte("A"), 300_000)
	l.cut.Store(1) // the first stream breaks in the middle
	l.standby("b")
	l.eventually("reported as failed", func() bool { return l.status().Reason != "" })
	if st := l.status(); !st.Late || !st.CopiedAt.IsZero() {
		t.Errorf("after a cut: %+v", st)
	}
	if cs, _ := l.b.store.StandbyCopies("data"); len(cs) != 0 {
		t.Errorf("a cut copy counts: %v", cs)
	}

	// Start again at once instead of in 30 seconds.
	again := func() {
		l.standby("")
		l.eventually("stopped", func() bool {
			l.a.s.Standby.mu.Lock()
			defer l.a.s.Standby.mu.Unlock()
			return len(l.a.s.Standby.jobs) == 0
		})
		l.standby("b")
	}
	again()
	l.eventually("copied", holds(first))
	l.eventually("reported as copied", func() bool { st := l.status(); return !st.Late && st.Reason == "" })
	if !strings.Contains(l.a.log.String(), "the whole volume was copied") {
		t.Errorf("a: %s", l.a.log)
	}

	second := bytes.Repeat([]byte("Z"), 300_000)
	if err := os.WriteFile(filepath.Join(l.a.store.Path("data"), "data"), second, 0o640); err != nil {
		t.Fatal(err)
	}
	was := l.status().CopiedAt
	again()
	l.eventually("copied again", holds(second))
	l.eventually("newer", func() bool { return l.status().CopiedAt.After(was) })
	if n := strings.Count(l.a.log.String(), "the whole volume was copied"); n != 1 {
		t.Errorf("%d full copies\na: %s", n, l.a.log)
	}
	if l.b.store.Exists("data") {
		t.Error("the copy shows as a volume")
	}

	l.standby("")
	for _, n := range []*moveNode{l.a, l.b} {
		l.eventually("removed on "+n.name, func() bool {
			n.s.Standby.mu.Lock()
			n.s.Standby.looked = time.Time{}
			n.s.Standby.mu.Unlock()
			vs, err := n.s.Standby.Store.StandbyVolumes()
			return err == nil && len(vs) == 0
		})
	}
	if _, err := l.a.store.Get("data"); err != nil {
		t.Error(err)
	}
}
