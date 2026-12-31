package master

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/savana-id/kontiner/internal/cluster"
	"github.com/savana-id/kontiner/internal/operation"
	"github.com/savana-id/kontiner/sdk"
)

func global(image, extra string) string {
	return strings.Replace(shop(image, 0, extra), "  replicas: 0\n", "  mode: global\n", 1)
}

// spread is how many instances each node has that are not to stop.
func (l *lab) spread() string {
	out := map[string]int{}
	for n, as := range l.live() {
		out[n] = len(as)
	}
	return strings.TrimPrefix(fmt.Sprint(out), "map")
}

func (l *lab) wantSpread(when, want string) {
	l.t.Helper()
	if got := l.spread(); got != want {
		l.t.Errorf("%s: %s, want %s", when, got, want)
	}
}

func (l *lab) recorded() int {
	l.t.Helper()
	rec, err := l.m.GetBox("shop")
	if err != nil {
		l.t.Fatal(err)
	}
	return rec.Bundle.Workloads[0].Spec.Replicas
}

func (l *lab) opCount() int {
	l.t.Helper()
	ops, err := l.m.Operations.List()
	if err != nil {
		l.t.Fatal(err)
	}
	return len(ops)
}

func (l *lab) register(n cluster.Node) {
	l.t.Helper()
	n.Arch, n.LastHeartbeat = "amd64", l.now
	if err := l.m.Nodes.Register(n); err != nil {
		l.t.Fatal(err)
	}
}

func TestGlobalFollowsNodes(t *testing.T) {
	sys := node(cluster.SystemWorkerName, 4000)
	sys.SystemWorker = true
	l := newLab(t, sys, node("a", 4000), node("b", 4000), node("tiny", 100))
	l.succeed(global("1", ""))
	l.wantSpread("applied", "[a:1 b:1]")
	if n := l.recorded(); n != 2 {
		t.Errorf("%d replicas recorded, want 2", n)
	}
	before, ops := l.ids(), l.opCount()
	l.settleSteps(20)
	if l.opCount() != ops {
		t.Errorf("%d operations although nothing changed", l.opCount()-ops)
	}
	l.register(node("c", 4000))
	l.settleSteps(10)
	l.wantSpread("c joined", "[a:1 b:1 c:1]")
	if n := l.recorded(); n != 3 {
		t.Errorf("%d replicas recorded, want 3", n)
	}
	for _, id := range before {
		if !strings.Contains(fmt.Sprint(l.ids()), id) {
			t.Errorf("a node that joined replaced %s", id)
		}
	}
	// The same manifest again changes nothing.
	rec, _ := l.m.GetBox("shop")
	l.succeed(global("1", ""))
	if again, _ := l.m.GetBox("shop"); again.Revision != rec.Revision {
		t.Errorf("revision %d after the same manifest, was %d", again.Revision, rec.Revision)
	}
	// The master shows a manifest that can be applied.
	man, err := l.m.Manifest("shop")
	if err != nil || strings.Contains(man.Manifest, "replicas") || !strings.Contains(man.Manifest, "mode: global") {
		t.Errorf("%v\n%s", err, man.Manifest)
	}
	it, err := l.m.KV.Get("nodes/tiny")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.m.KV.Put("nodes/tiny", []byte(strings.Replace(string(it.Value), `"cpuMillis":100,`, `"cpuMillis":1000,`, 1)), it.Revision); err != nil {
		t.Fatal(err)
	}
	l.steps(3 * time.Minute)
	l.wantSpread("tiny has room", "[a:1 b:1 c:1 tiny:1]")
}

func TestGlobalUpdateKeepsEveryNodeServed(t *testing.T) {
	for _, tc := range []struct {
		extra    string
		min, max int // instances of a node, stopping ones included
	}{
		{"", 1, 2},
		{"  rollout: {maxSurge: 0, maxUnavailable: 1}\n", 0, 1},
	} {
		l := newLab(t, node("a", 4000), node("b", 4000), node("c", 4000))
		l.succeed(global("1", tc.extra))
		ready3 := func() {
			all, _, _ := l.m.assignments()
			nodes, _, _ := l.m.nodeMap()
			total, readyN := map[string]int{}, map[string]int{}
			for _, a := range all {
				total[a.Node]++
				if ready(a, nodes) && !a.Stop {
					readyN[a.Node]++
				}
			}
			served := 0
			for _, n := range []string{"a", "b", "c"} {
				if total[n] > tc.max || readyN[n] < tc.min {
					t.Errorf("%q: %s has %d, %d of them ready", tc.extra, n, total[n], readyN[n])
				}
				if readyN[n] > 0 {
					served++
				}
			}
			if served < 2 {
				t.Errorf("%q: only %d nodes served", tc.extra, served)
			}
		}
		if op := l.until(l.applyDoc(global("2", tc.extra)).ID, ready3); op.Phase != operation.Succeeded {
			t.Fatalf("%s %s", op.Phase, op.Reason)
		}
		l.wantSpread("updated", "[a:1 b:1 c:1]")
	}
}

func TestGlobalSelectorCordonAndDrain(t *testing.T) {
	l := newLab(t, node("a", 4000), node("b", 4000), node("c", 4000))
	l.label("a", map[string]string{"disk": "ssd"})
	l.label("b", map[string]string{"disk": "ssd"})
	sel := "  nodeSelector: {disk: ssd}\n"
	l.succeed(global("1", sel))
	l.wantSpread("selector", "[a:1 b:1]")
	l.label("c", map[string]string{"disk": "ssd"})
	l.settleSteps(10)
	l.wantSpread("c labelled", "[a:1 b:1 c:1]")
	l.label("c", nil, "disk")
	l.steps(3 * time.Minute)
	l.wantSpread("label removed", "[a:1 b:1 c:1]")

	// A cordoned node keeps what it has, until it is uncordoned.
	if _, err := l.m.Nodes.Cordon("b"); err != nil {
		t.Fatal(err)
	}
	was := l.live()["b"][0].InstanceID
	l.succeed(global("2", sel))
	l.wantSpread("updated", "[a:1 b:1]") // c has no label for a new one
	if l.live()["b"][0].InstanceID != was {
		t.Error("the update replaced the instance on the cordoned node")
	}
	if _, err := l.m.Nodes.Uncordon("b"); err != nil {
		t.Fatal(err)
	}
	l.steps(3 * time.Minute)
	l.wantSpread("uncordoned", "[a:1 b:1]")
	if l.live()["b"][0].InstanceID == was {
		t.Error("the instance is still the old one after the uncordon")
	}

	p := l.preview("a")
	w := workloadOf(t, p, "shop")
	if len(w.Instances) != 1 || w.Instances[0].Outcome != sdk.DrainStops || !strings.Contains(w.Instances[0].Reason, "mode global") {
		t.Errorf("preview %+v", w)
	}
	l.drainAndCompare("a", p)
	l.wantSpread("drained", "[b:1]")
	if n := l.recorded(); n != 1 {
		t.Errorf("%d replicas recorded, want 1", n)
	}
	// Even the last one goes, and comes back.
	st, err := l.m.DrainNode("b", "ops/alice")
	if err != nil {
		t.Fatal(err)
	}
	l.runOps(st.Operations, nil)
	l.wantSpread("all drained", "[]")
	if _, err := l.m.Nodes.SetDrain("a", false); err != nil {
		t.Fatal(err)
	}
	if _, err := l.m.Nodes.Uncordon("a"); err != nil {
		t.Fatal(err)
	}
	l.steps(3 * time.Minute)
	l.wantSpread("a is back", "[a:1]")
}

func TestGlobalSilentNode(t *testing.T) {
	l := lostLab(t, global("1", ""), 4000, 4000)
	l.silent["b"] = true
	l.steps(3 * time.Minute)
	l.wantSpread("silent", "[a:1 b:1]")
	// It does not hold up an update.
	l.succeed(global("2", ""))
	if l.on("a") != 1 {
		t.Errorf("a has %d", l.on("a"))
	}
	delete(l.silent, "b")
	l.steps(5 * time.Minute)
	l.wantSpread("back", "[a:1 b:1]")
	for n, as := range l.live() {
		if !strings.HasSuffix(as[0].Spec.Image, ":2") {
			t.Errorf("%s runs %s", n, as[0].Spec.Image)
		}
	}
}

func TestGlobalFailures(t *testing.T) {
	l := newLab(t, node("a", 100), node("b", 100))
	if op := l.until(l.applyDoc(global("1", "")).ID, nil); op.Phase != operation.Failed || !strings.Contains(op.Reason, "a: insufficient cpu") {
		t.Errorf("no node has room: %s %s", op.Phase, op.Reason)
	}
	l = newLab(t, node("a", 4000), node("b", 4000))
	l.succeed(global("1", ""))
	// A failed instance is replaced on its own node.
	a := l.live()["a"][0]
	l.lost[a.InstanceID] = true
	l.steps(3 * time.Minute)
	l.wantSpread("one failed", "[a:1 b:1]")
	// The number is not for a patch, and a patch of something else works.
	if _, err := l.m.PatchWorkload("shop", "web", []byte(`{"replicas": 3}`), 0, "", "ops/ci"); err == nil || !strings.Contains(err.Error(), "replicas cannot be set") {
		t.Errorf("patch of replicas: %v", err)
	}
	l.patch(`{"env":[{"name":"A","value":"1"}]}`, 0)
	l.settleSteps(20)
	l.wantSpread("patched", "[a:1 b:1]")
	// To and from a number of replicas.
	l.succeed(shop("1", 3, ""))
	if n := l.on("a") + l.on("b"); n != 3 {
		t.Errorf("%d instances, want 3", n)
	}
	l.succeed(global("1", ""))
	l.wantSpread("global again", "[a:1 b:1]")
}

func TestGlobalCountsForLimit(t *testing.T) {
	l := newLab(t, node("a", 4000), node("b", 4000))
	cpu := "1"
	if _, err := l.m.SetBoxLimits("shop", BoxLimitsChange{CPU: &cpu}, "ops/alice", l.now); err != nil {
		t.Fatal(err)
	}
	l.succeed(global("1", ""))
	l.register(node("c", 4000))
	l.settleSteps(10)
	l.wantSpread("a third node", "[a:1 b:1 c:1]") // over the limit, by the node
	l.refused(strings.Replace(global("1", ""), "cpu: 500m", "cpu: 600m", 1), "over its limit")
	if l.recorded() != 3 {
		t.Errorf("%d recorded", l.recorded())
	}
}
