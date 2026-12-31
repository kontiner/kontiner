package agent

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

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
	for end := time.Now().Add(30 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		l.turn()
		if ok() {
			return
		}
	}
	l.t.Fatalf("not %s\na: %s\nb: %s", what, l.a.log, l.b.log)
}

func (l *moveLab) status() master.StandbyStatus {
	l.t.Helper()
	vs, err := l.m.ListVolumes()
	if err != nil || len(vs) != 1 || vs[0].Standby == nil {
		l.t.Fatalf("%+v %v", vs, err)
	}
	return *vs[0].Standby
}

// The copy goes through the real API, with a fake btrfs tool.
func TestStandbyCopies(t *testing.T) {
	l := newMoveLab(t, "data")
	for _, n := range []*moveNode{l.a, l.b} {
		sv := volume.BtrfsSubvolumer{Binary: filepath.Join(n.bin, "btrfs")}
		n.s.Standby = &Standby{Store: n.store, Snap: volume.BtrfsSnapshotter{BtrfsSubvolumer: sv},
			Stream: volume.BtrfsStream{Binary: sv.Binary}, API: n.s.API.(StandbyAPI), Log: n.log}
	}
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
