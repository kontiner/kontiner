package master

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/savana-id/kontiner/internal/cluster"
	"github.com/savana-id/kontiner/internal/manifest"
)

// stateful is Box db with one volume; size is the member's, or "".
func stateful(tag, size string) string {
	if size != "" {
		size = ", size: " + size
	}
	return `apiVersion: kontiner.io/v1alpha1
kind: Box
metadata: {name: db}
spec: {members: [{kind: Workload, name: pg}, {kind: Volume, name: data` + size + `}]}
---
apiVersion: kontiner.io/v1alpha1
kind: Workload
metadata: {name: pg}
spec:
  image: registry.lab.example/pg:` + tag + `
  replicas: 1
  resources: {requests: {cpu: 100m, memory: 64Mi}}
  volumes: [{name: data, mountPath: /data}]
`
}

func (l *lab) size(vol string) int64 {
	l.t.Helper()
	s, err := l.m.volumeSizes()
	if err != nil {
		l.t.Fatal(err)
	}
	return s[vol]
}

func (l *lab) refused(doc, want string) {
	l.t.Helper()
	b, err := manifest.Parse(strings.NewReader(doc))
	if err != nil {
		l.t.Fatal(err)
	}
	if _, err := l.m.ApplyBox(b, "", "ops/alice"); !errors.Is(err, manifest.ErrInvalid) || !strings.Contains(err.Error(), want) {
		l.t.Errorf("apply: %v, want %q", err, want)
	}
}

func TestVolumeSizes(t *testing.T) {
	l := newLab(t, node("a", 4000))
	l.succeed(stateful("1", ""))
	id := l.of("db", "pg")[0].InstanceID
	if n := l.size("data"); n != 0 {
		t.Errorf("no size: %d", n)
	}
	l.succeed(stateful("1", "2Gi"))
	l.succeed(stateful("1", "3Gi"))
	if n := l.size("data"); n != 3<<30 {
		t.Errorf("grown: %d", n)
	}
	if got := l.of("db", "pg")[0].InstanceID; got != id {
		t.Error("a new size replaced the instance")
	}
	l.refused(stateful("1", "2Gi"), "can only grow: its size is 3Gi, not 2Gi")
	n, err := l.m.Nodes.Get("a")
	if err != nil {
		t.Fatal(err)
	}
	if s, count, err := l.m.NodeVolumeSizes(n, l.now); err != nil || s["data"] != 3<<30 || count {
		t.Errorf("for the worker: %v %v %v", s, count, err)
	}

	// A rollback keeps the size, and a manifest without one does too.
	r, err := l.m.RollbackBox("db", 1, 0, "", "ops/alice")
	if err != nil {
		t.Fatal(err)
	}
	l.until(r.Operation.ID, nil)
	if n := l.size("data"); n != 3<<30 {
		t.Errorf("after a rollback: %d", n)
	}
	l.succeed(stateful("2", ""))
	if n := l.size("data"); n != 3<<30 {
		t.Errorf("without a size in the manifest: %d", n)
	}
	l.succeed(stateful("2", "none"))
	if s, _, _ := l.m.NodeVolumeSizes(n, l.now); s["data"] != 0 || len(s) != 1 {
		t.Errorf("size none: the worker must remove the limit: %v", s)
	}
}

func TestBoxStorageLimit(t *testing.T) {
	l := newLab(t, node("a", 4000))
	l.succeed(stateful("1", ""))
	storage := func(s string) (BoxLimitsStatus, error) {
		return l.m.SetBoxLimits("db", BoxLimitsChange{Storage: &s}, "ops/alice", l.now)
	}
	report := func(u map[string]cluster.VolumeUsage, features ...string) {
		t.Helper()
		if _, err := l.m.ReportStatus("a", cluster.Report{AgentVersion: l.m.Version, At: l.now, Volumes: []string{"data"}, Features: features, VolumeUsage: u}); err != nil {
			t.Fatal(err)
		}
	}
	used := func(n uint64) map[string]cluster.VolumeUsage {
		return map[string]cluster.VolumeUsage{"data": {UsedBytes: &n, Unlimited: true}}
	}
	report(nil)
	if _, err := storage("20Gi"); !errors.Is(err, ErrNotMeasured) {
		t.Errorf("an agent that cannot measure: %v", err)
	}
	report(nil, cluster.FeatureStorageLimits)
	if _, err := storage("20Gi"); !errors.Is(err, ErrMeasuring) {
		t.Errorf("not measured yet: %v", err)
	}
	n, _ := l.m.Nodes.Get("a")
	if _, count, _ := l.m.NodeVolumeSizes(n, l.now); !count {
		t.Error("the worker was not asked to measure")
	}
	if _, count, _ := l.m.NodeVolumeSizes(n, l.now.Add(2*time.Hour)); count {
		t.Error("the worker measures for ever")
	}
	// 10Gi and a fifth is 12Gi, and 1Gi for the instance.
	report(used(10<<30), cluster.FeatureStorageLimits)
	if _, err := storage("12Gi"); !errors.Is(err, ErrBoxLimit) || !strings.Contains(err.Error(), "needs 13Gi") || !strings.Contains(err.Error(), "data 12Gi") {
		t.Errorf("too low: %v", err)
	}
	if n := l.size("data"); n != 0 {
		t.Errorf("a refused limit gave the volume a size: %d", n)
	}
	st, err := storage("14Gi")
	if err != nil || st.Volumes["data"] != 12<<30 || st.Needed.StorageBytes != 13<<30 || !slices.Equal(st.UnenforcedStorage, []string{"pg"}) {
		t.Fatalf("%+v %v", st, err)
	}
	l.refused(stateful("1", "14Gi"), "storage: needs 15Gi, the limit is 14Gi, 1Gi is left")
	l.refused(stateful("1", "none"), "size none is not possible")

	// A new volume gets the default, and the workload a limit once it changes.
	l.refused(strings.Replace(stateful("2", ""), "name: data}]", "name: data}, {kind: Volume, name: logs}, {kind: Volume, name: more}]", 1), "needs 15Gi")
	l.succeed(stateful("2", ""))
	if got := l.of("db", "pg")[0].Spec.Resources.Limits.Storage; got != "1Gi" {
		t.Errorf("storage limit of the instance: %q", got)
	}
}

func TestVolumeWarnings(t *testing.T) {
	l := newLab(t, node("a", 4000))
	l.succeed(stateful("1", "1Gi"))
	for _, c := range []struct {
		used uint64
		can  []string
		want string
	}{
		{800 << 20, []string{cluster.FeatureStorageLimits}, ""},
		{880 << 20, []string{cluster.FeatureStorageLimits}, "volume data on a is 85% full"},
		{0, nil, "cannot apply it"},
	} {
		if _, err := l.m.ReportStatus("a", cluster.Report{AgentVersion: l.m.Version, At: l.now, Volumes: []string{"data"}, Features: c.can,
			VolumeUsage: map[string]cluster.VolumeUsage{"data": {UsedBytes: &c.used, Unlimited: true}}}); err != nil {
			t.Fatal(err)
		}
		st, err := l.m.GetBoxStatus("db")
		if err != nil {
			t.Fatal(err)
		}
		if got := strings.Join(st.Warnings, "; "); (c.want == "") != (got == "") || !strings.Contains(got, c.want) {
			t.Errorf("%d used: %q, want %q", c.used, got, c.want)
		}
	}
}
