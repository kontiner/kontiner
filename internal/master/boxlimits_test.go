package master

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/savana-id/kontiner/internal/cluster"
	"github.com/savana-id/kontiner/internal/manifest"
	"github.com/savana-id/kontiner/internal/store"
)

func limitChange(cpu, memory string) BoxLimitsChange {
	return BoxLimitsChange{CPU: &cpu, Memory: &memory}
}

// limitedBundle is Box web with a fixed number of replicas.
func limitedBundle(t *testing.T, replicas int, cpuLimit string) *manifest.Bundle {
	t.Helper()
	b := bundle(t, "registry.lab.example/web:1")
	w := &b.Workloads[0].Spec
	w.Replicas, w.Scaling.Mode, w.Resources.Limits.CPU = replicas, "manual", cpuLimit
	return b
}

func TestBoxLimits(t *testing.T) {
	m, _ := Bootstrap(t.TempDir())
	t.Cleanup(func() { m.Close() })
	now := time.Now()
	apply := func(b *manifest.Bundle) (ApplyResult, error) {
		t.Helper()
		r, err := m.ApplyBox(b, "", "ops/alice")
		if err == nil {
			_, _ = m.AbortOperation(r.Operation.ID, "test")
		}
		return r, err
	}
	// Before the first apply: 3 x 100m and 3 x 64Mi fit, 4 do not.
	if _, err := m.SetBoxLimits("web", limitChange("300m", "1Gi"), "ops/alice", now); err != nil {
		t.Fatal(err)
	}
	_, err := apply(limitedBundle(t, 4, ""))
	if !errors.Is(err, manifest.ErrInvalid) || !strings.Contains(err.Error(), "needs 400m, the limit is 300m") {
		t.Fatalf("over the limit: %v", err)
	}
	if ops, _ := m.Operations.List(); len(ops) != 0 {
		t.Errorf("a refused apply left operations: %+v", ops)
	}
	r, err := apply(limitedBundle(t, 3, ""))
	if err != nil {
		t.Fatal(err)
	}
	if got := r.Box.Bundle.Workloads[0].Spec.Resources.Limits.CPU; got != "100m" {
		t.Errorf("default CPU limit %q, want the request", got)
	}
	if again, err := apply(limitedBundle(t, 3, "")); err != nil || again.Changed {
		t.Errorf("the same manifest again: changed %t, %v", again.Changed, err)
	}
	if _, err := m.PatchWorkload("web", "web", []byte(`{"replicas":4}`), 0, "", "ops/alice"); !errors.Is(err, manifest.ErrInvalid) {
		t.Errorf("a patch over the limit: %v", err)
	}

	// A limit below the need is refused and changes nothing.
	if _, err := m.SetBoxLimits("web", limitChange("200m", "1Gi"), "ops/alice", now); !errors.Is(err, ErrBoxLimit) {
		t.Errorf("limit below the need: %v", err)
	}
	for _, bad := range []string{"0", "-1", "lots"} {
		if _, err := m.SetBoxLimits("web", limitChange(bad, ""), "ops/alice", now); !errors.Is(err, ErrInvalidLimit) {
			t.Errorf("limit %q: %v", bad, err)
		}
	}

	// An apply, a rollback, and a delete keep it.
	if _, err := apply(limitedBundle(t, 1, "")); err != nil {
		t.Fatal(err)
	}
	if rb, err := m.RollbackBox("web", 1, 0, "", "ops/alice"); err != nil {
		t.Fatal(err)
	} else {
		_, _ = m.AbortOperation(rb.Operation.ID, "test")
	}
	if _, err := m.DeleteBox("web", "", "ops/alice"); err != nil {
		t.Fatal(err)
	}
	if _, err := m.GetBox("web"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("after the delete: %v", err)
	}
	st, err := m.GetBoxLimits("web")
	if err != nil || st.CPU != "300m" || st.Memory != "1Gi" || st.UpdatedBy != "ops/alice" {
		t.Errorf("limits after apply, rollback and delete: %+v %v", st, err)
	}
	if st, err = m.SetBoxLimits("web", limitChange("", ""), "ops/alice", now); err != nil || st.CPU != "" {
		t.Errorf("remove: %+v %v", st, err)
	}
	if _, err := m.KV.Get(boxLimitsKey("web")); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("removed limits are still stored: %v", err)
	}
}

// A limit does not replace the instances of a workload that did not change.
func TestBoxLimitLeavesRunningWorkloads(t *testing.T) {
	m, _ := Bootstrap(t.TempDir())
	t.Cleanup(func() { m.Close() })
	r, err := m.ApplyBox(limitedBundle(t, 1, ""), "", "ops/alice")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = m.AbortOperation(r.Operation.ID, "test")
	st, err := m.SetBoxLimits("web", limitChange("1", ""), "ops/alice", time.Now())
	if err != nil || len(st.Unenforced) != 1 {
		t.Fatalf("%+v %v", st, err)
	}
	if rec, _ := m.GetBox("web"); rec.Revision != 1 {
		t.Errorf("setting a limit recorded revision %d", rec.Revision)
	}
	same, err := m.ApplyBox(limitedBundle(t, 1, ""), "", "ops/alice")
	if err != nil || same.Changed {
		t.Fatalf("the same manifest: changed %t, %v", same.Changed, err)
	}
	_, _ = m.AbortOperation(same.Operation.ID, "test")
	scaled, err := m.PatchWorkload("web", "web", []byte(`{"replicas":2}`), 0, "", AutoscalerCaller)
	if err != nil || scaled.Box.Bundle.Workloads[0].Spec.Resources.Limits.CPU != "" {
		t.Fatalf("scaling set a CPU limit: %+v %v", scaled.Box.Bundle.Workloads[0].Spec.Resources, err)
	}
	_, _ = m.AbortOperation(scaled.Operation.ID, "test")
	b := limitedBundle(t, 2, "")
	b.Workloads[0].Spec.Image = "registry.lab.example/web:2"
	changed, err := m.ApplyBox(b, "", "ops/alice")
	if err != nil || changed.Box.Bundle.Workloads[0].Spec.Resources.Limits.CPU != "100m" {
		t.Fatalf("a changed workload: %+v %v", changed.Box, err)
	}
}

func TestBoxNeeds(t *testing.T) {
	b := limitedBundle(t, 1, "250m")
	if got, want := boxNeeds(b, nil).Resources, (cluster.Resources{CPUMillis: 250, MemBytes: 64 << 20}); got != want {
		t.Errorf("fixed: %+v, want %+v", got, want)
	}
	b.Workloads[0].Spec.Scaling = manifest.Scaling{MaxReplicas: 5}
	b.CronJobs = []manifest.Named[manifest.CronJobSpec]{{Name: "report", Spec: manifest.CronJobSpec{Job: manifest.WorkloadSpec{
		Resources: manifest.Resources{Requests: manifest.ResourceList{CPU: "1", Memory: "1Gi"}, Limits: manifest.ResourceList{Memory: "2Gi"}}}}}}
	if got, want := boxNeeds(b, nil).Resources, (cluster.Resources{CPUMillis: 5*250 + 1000, MemBytes: 5*64<<20 + 2<<30}); got != want {
		t.Errorf("scaled with a CronJob: %+v, want %+v", got, want)
	}
	// Over the limit already: what needs no more is still allowed.
	l := BoxLimits{CPU: "1"}
	if over := l.exceeded(boxNeeds(b, nil), boxNeeds(b, nil)); len(over) != 0 {
		t.Errorf("no growth: %v", over)
	}
}
