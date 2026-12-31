package master

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/savana-id/kontiner/internal/manifest"
)

const horizontal = "  scaling: {mode: horizontal, minReplicas: 1, maxReplicas: %d, targetCPUUtilization: 0.5}\n"

func hpaShop(replicas, maxReplicas int) string {
	return shop("1", replicas, fmt.Sprintf(horizontal, maxReplicas))
}

// settle steps until no Box has an operation in progress.
func (l *lab) settle() {
	l.t.Helper()
	for i := 0; i < 80; i++ {
		open, err := l.m.OpenBoxes()
		if err != nil {
			l.t.Fatal(err)
		}
		if len(open) == 0 {
			l.step()
			return
		}
		l.step()
	}
	l.t.Fatal("operations did not finish")
}

// scale reports CPU use, runs one autoscaler pass at now+d, and settles.
func (l *lab) scale(cores float64, d time.Duration) {
	l.t.Helper()
	l.cores, l.now = &cores, l.now.Add(d)
	l.workers()
	if err := l.m.ScaleWorkloads(l.now); err != nil {
		l.t.Fatal(err)
	}
	l.settle()
}

func (l *lab) replicas() (recorded, live int) {
	rec, _, err := l.m.getBox("shop")
	if err != nil {
		l.t.Fatal(err)
	}
	return rec.Bundle.Workloads[0].Spec.Replicas, len(l.ids())
}

func TestAutoscaleFromReportedCPU(t *testing.T) {
	l := newLab(t, node("a", 8000), node("b", 8000))
	l.until(l.applyDoc(hpaShop(2, 6)).ID, nil)

	// Without CPU samples nothing changes.
	l.cores = nil
	l.workers()
	if err := l.m.ScaleWorkloads(l.now); err != nil {
		t.Fatal(err)
	}
	if open, _ := l.m.OpenBoxes(); len(open) != 0 {
		t.Fatalf("scaled without samples: %v", open)
	}

	// 0.5 cores of a 500m request is 100% against a 50% target: double.
	l.scale(0.5, 15*time.Second)
	if rec, live := l.replicas(); rec != 4 || live != 4 {
		t.Fatalf("scale up: recorded %d, live %d, want 4", rec, live)
	}
	st := l.m.Autoscaler.Statuses()
	if len(st) != 1 || st[0].Workload != "shop/web" || st[0].Desired != 4 {
		t.Errorf("status: %+v", st)
	}

	// Applying the manifest again keeps the autoscaled count.
	r, err := l.m.ApplyBox(mustParse(t, hpaShop(2, 6)), "", "ops/ci")
	if err != nil {
		t.Fatal(err)
	}
	l.until(r.Operation.ID, nil)
	if rec, live := l.replicas(); r.Changed || rec != 4 || live != 4 {
		t.Fatalf("re-apply: changed %v, recorded %d, live %d", r.Changed, rec, live)
	}
	// A lower max bounds it at once.
	l.until(l.applyDoc(hpaShop(2, 3)).ID, nil)
	if rec, _ := l.replicas(); rec != 3 {
		t.Fatalf("max 3: recorded %d", rec)
	}

	// Low use scales down, but only after cooldown and stabilization.
	l.scale(0.05, 15*time.Second)
	if rec, _ := l.replicas(); rec != 3 {
		t.Fatalf("scaled down before the stabilization window: %d", rec)
	}
	for i := 0; i < 8; i++ {
		l.scale(0.05, time.Minute)
	}
	if rec, live := l.replicas(); rec != 1 || live != 1 {
		t.Fatalf("scale down: recorded %d, live %d, want 1", rec, live)
	}
}

// Samples older than HeartbeatGrace do not count.
func TestAutoscaleIgnoresStaleSamples(t *testing.T) {
	l := newLab(t, node("a", 8000))
	l.until(l.applyDoc(hpaShop(1, 4)).ID, nil)
	busy := 2.0
	l.cores = &busy
	l.workers()
	if err := l.m.ScaleWorkloads(l.now.Add(HeartbeatGrace + time.Second)); err != nil {
		t.Fatal(err)
	}
	if open, _ := l.m.OpenBoxes(); len(open) != 0 {
		t.Fatal("scaled on stale samples")
	}
}

// Workloads that leave horizontal scaling are forgotten.
func TestAutoscaleForgetsRemovedWorkloads(t *testing.T) {
	l := newLab(t, node("a", 8000))
	l.until(l.applyDoc(hpaShop(1, 4)).ID, nil)
	l.scale(0.25, 0)
	if len(l.m.Autoscaler.Statuses()) != 1 {
		t.Fatal("no status")
	}
	l.until(l.applyDoc(shop("1", 1, "  scaling: {mode: manual}\n")).ID, nil)
	if err := l.m.ScaleWorkloads(l.now); err != nil {
		t.Fatal(err)
	}
	if st := l.m.Autoscaler.Statuses(); len(st) != 0 {
		t.Fatalf("kept %+v", st)
	}
}

func mustParse(t *testing.T, doc string) *manifest.Bundle {
	t.Helper()
	b, err := manifest.Parse(strings.NewReader(doc))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// withAutoscaler adds an Autoscaler of the workload web to a manifest.
func withAutoscaler(doc string, minReplicas, maxReplicas int) string {
	return strings.Replace(doc, "{kind: Workload, name: web}", "{kind: Workload, name: web}, {kind: Autoscaler, name: cpu}", 1) +
		fmt.Sprintf("---\napiVersion: kontiner.io/v1alpha1\nkind: Autoscaler\nmetadata: {name: cpu}\nspec: {workload: web, minReplicas: %d, maxReplicas: %d, targetCPUUtilization: 0.5}\n", minReplicas, maxReplicas)
}

func (l *lab) wantReplicas(what string, want int) {
	l.t.Helper()
	if rec, live := l.replicas(); rec != want || live != want {
		l.t.Fatalf("%s: recorded %d, live %d, want %d", what, rec, live, want)
	}
}

// applyLegacy records a Box as an older master did: a workload without a
// scaling key scales by default.
func (l *lab) applyLegacy(replicas int) {
	l.t.Helper()
	r, err := l.m.applyBox(mustParse(l.t, shop("1", replicas, "")), "", "ops/ci", true, origin{action: ActionApply})
	if err != nil {
		l.t.Fatal(err)
	}
	l.until(r.Operation.ID, nil)
}

func TestAutoscalerKind(t *testing.T) {
	l := newLab(t, node("a", 8000), node("b", 8000))
	scaled := func(replicas, lo, hi int) string { return withAutoscaler(shop("1", replicas, ""), lo, hi) }
	l.until(l.applyDoc(scaled(1, 2, 6)).ID, nil)
	l.wantReplicas("starts at the minimum", 2)

	l.scale(0.5, 15*time.Second)
	l.wantReplicas("scale up", 4)
	list, err := l.m.ListAutoscalers()
	if err != nil || len(list) != 1 || list[0].Name != "cpu" || list[0].Workload != "web" || list[0].Replicas != 4 ||
		list[0].TargetCPUUtilization != 0.5 || list[0].CPUUtilization == nil || *list[0].CPUUtilization != 1 {
		t.Fatalf("%+v %v", list, err)
	}
	ids := l.ids()

	// The same manifest records nothing, and what is recorded can be read back.
	r, err := l.m.ApplyBox(mustParse(t, scaled(1, 2, 6)), "", "ops/ci")
	if err != nil || r.Changed {
		t.Fatalf("again: changed %v, %v", r.Changed, err)
	}
	l.until(r.Operation.ID, nil)
	out, err := l.m.Manifest("shop")
	if err != nil || !strings.Contains(out.Manifest, "kind: Autoscaler") || strings.Contains(out.Manifest, "scaling:") {
		t.Fatalf("%s %v", out.Manifest, err)
	}
	if p, err := l.m.PreviewApply(mustParse(t, out.Manifest)); err != nil || p.Changed {
		t.Fatalf("the manifest of the Box: %+v %v", p, err)
	}

	// Without the Autoscaler nothing stops, also at the next applies.
	for i := range 2 {
		l.until(l.apply("1", 1).ID, nil)
		l.wantReplicas(fmt.Sprint("removed, apply ", i), 4)
	}
	if now := l.ids(); fmt.Sprint(now) != fmt.Sprint(ids) {
		t.Errorf("instances were replaced: %v, then %v", ids, now)
	}
	l.scale(2, 15*time.Second)
	l.wantReplicas("no Autoscaler, high load", 4)
	// Until the declared count changes.
	l.until(l.apply("1", 3).ID, nil)
	l.wantReplicas("declared 3", 3)
	l.until(l.apply("1", 3).ID, nil)
	l.wantReplicas("declared 3 again", 3)

	// 0 stops it, whatever the Autoscaler says.
	l.until(l.applyDoc(scaled(3, 2, 6)).ID, nil)
	l.until(l.applyDoc(scaled(0, 2, 6)).ID, nil)
	l.scale(2, 15*time.Second)
	l.wantReplicas("stopped", 0)
	l.until(l.applyDoc(scaled(9, 2, 6)).ID, nil)
	l.wantReplicas("declared above the maximum", 6)
}

// A count set by hand is not held: the next apply has the manifest's.
func TestManualCountIsNotHeld(t *testing.T) {
	l := newLab(t, node("a", 8000))
	l.until(l.apply("1", 1).ID, nil)
	r, err := l.m.PatchWorkload("shop", "web", []byte(`{"replicas":3}`), 0, "", "ops/ci")
	if err != nil {
		t.Fatal(err)
	}
	l.until(r.Operation.ID, nil)
	l.until(l.apply("1", 1).ID, nil)
	l.wantReplicas("re-apply", 1)
}

// No Autoscaler, no scaling.
func TestNoScalingByDefault(t *testing.T) {
	l := newLab(t, node("a", 8000))
	l.until(l.apply("1", 1).ID, nil)
	l.scale(2, 15*time.Second)
	l.wantReplicas("high load", 1)
	// A patch that removes the key does not bring the old default back.
	r, err := l.m.PatchWorkload("shop", "web", []byte(`{"scaling":null}`), 0, "", "ops/ci")
	if err != nil {
		t.Fatal(err)
	}
	l.until(r.Operation.ID, nil)
	l.scale(2, 15*time.Second)
	l.wantReplicas("key removed by a patch", 1)
}

// A Box that an older master recorded scales by default until it is applied.
func TestDefaultScalingEndsAtTheNextApply(t *testing.T) {
	warnings := func(l *lab) string {
		st, err := l.m.GetBoxStatus("shop")
		if err != nil {
			t.Fatal(err)
		}
		return strings.Join(st.Warnings, "\n")
	}
	l := newLab(t, node("a", 8000), node("b", 8000))
	l.applyLegacy(1)
	if w := warnings(l); !strings.Contains(w, "workload web scales between 1 and 2 replicas by default") {
		t.Errorf("warnings: %q", w)
	}
	l.scale(2, 15*time.Second)
	l.wantReplicas("still scales", 2)

	// Applying its own manifest keeps the scaling, now with an Autoscaler.
	out, err := l.m.Manifest("shop")
	if err != nil || !strings.Contains(out.Manifest, "kind: Autoscaler") || !strings.Contains(out.Manifest, "replicas: 1\n") {
		t.Fatalf("%s %v", out.Manifest, err)
	}
	ids := fmt.Sprint(l.ids())
	// A drain or a failover applies the Box again, not its owner.
	rec, err := l.m.GetBox("shop")
	if err != nil {
		t.Fatal(err)
	}
	if r, err := l.m.reapplyBox(rec, "ops/ci"); err != nil || r.Changed {
		t.Fatalf("reapply: changed %v, %v", r.Changed, err)
	} else {
		l.until(r.Operation.ID, nil)
	}
	if warnings(l) == "" {
		t.Error("a reapply ended the scaling")
	}

	l.until(l.apply("1", 1).ID, nil)
	l.wantReplicas("applied: keeps the count", 2)
	if now := fmt.Sprint(l.ids()); now != ids {
		t.Errorf("instances were replaced: %s, then %s", ids, now)
	}
	if w := warnings(l); w != "" {
		t.Errorf("warnings: %q", w)
	}
	for range 8 {
		l.scale(0.01, time.Minute)
	}
	l.wantReplicas("no load", 2)
}

// Moving from the scaling key to an Autoscaler replaces no instance.
func TestMoveToAutoscaler(t *testing.T) {
	l := newLab(t, node("a", 8000), node("b", 8000))
	l.until(l.applyDoc(hpaShop(2, 6)).ID, nil)
	l.scale(0.5, 15*time.Second)
	l.wantReplicas("scaling key", 4)
	ids := fmt.Sprint(l.ids())
	l.until(l.applyDoc(withAutoscaler(shop("1", 2, ""), 1, 6)).ID, nil)
	l.wantReplicas("Autoscaler", 4)
	if now := fmt.Sprint(l.ids()); now != ids {
		t.Errorf("instances were replaced: %s, then %s", ids, now)
	}
}

// Stopping a workload does not wait for an endpoint or a backend.
func TestStopBehindIngress(t *testing.T) {
	l := newLab(t, node("a", 8000))
	doc := func(replicas int) string {
		return strings.Replace(shop("1", replicas, ""), "{kind: Service, name: web}", "{kind: Service, name: web}, {kind: Ingress, name: web}", 1) +
			"---\napiVersion: kontiner.io/v1alpha1\nkind: Ingress\nmetadata: {name: web}\nspec: {host: shop.lab.example, path: /, service: web, tlsRef: shop-tls}\n"
	}
	op := l.until(l.applyDoc(doc(0)).ID, nil)
	if op.Phase != "Succeeded" {
		t.Fatalf("%s: %s", op.Phase, op.Reason)
	}
	l.wantReplicas("stopped", 0)
}
