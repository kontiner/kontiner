package master

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/savana-id/kontiner/internal/cluster"
	"github.com/savana-id/kontiner/internal/operation"
)

// routedShop is a lab with a Box behind an Ingress that has rolled out, and
// whose ingress controller confirms nothing more.
func routedShop(t *testing.T, replicas int) *lab {
	t.Helper()
	l := newLab(t, node("a", 8000), node("b", 8000))
	if op := l.until(l.applyDoc(withIngress(shop("1", replicas, ""))).ID, nil); op.Phase != operation.Succeeded {
		t.Fatalf("%+v", op)
	}
	l.ingress = false
	return l
}

func (l *lab) ack() {
	l.t.Helper()
	c, err := l.m.IngressConfig()
	if err != nil {
		l.t.Fatal(err)
	}
	if _, err := l.m.AckIngress("a", "", c.Generation); err != nil {
		l.t.Fatal(err)
	}
}

// split returns the instances of the shop that run, those that retire, and
// those that are told to stop.
func (l *lab) split() (run, retire, stop []string) {
	l.t.Helper()
	all, _, err := l.m.assignments()
	if err != nil {
		l.t.Fatal(err)
	}
	for id, a := range all {
		switch {
		case a.Stop:
			stop = append(stop, id)
		case a.Retire != nil:
			retire = append(retire, id)
		default:
			run = append(run, id)
		}
	}
	return
}

func (l *lab) routed(id string) bool {
	l.t.Helper()
	c, err := l.m.IngressConfig()
	if err != nil {
		l.t.Fatal(err)
	}
	return slices.ContainsFunc(c.Routes[0].Backends, func(b Backend) bool { return b.Instance == id })
}

// Each planned stop takes the instance out of the routes first, and stops it
// only when the ingress controller has confirmed them.
func TestStopWaitsForIngress(t *testing.T) {
	apply := func(doc string) func(*lab) { return func(l *lab) { l.applyDoc(withIngress(doc)) } }
	must := func(l *lab, err error) {
		if err != nil {
			l.t.Fatal(err)
		}
	}
	for name, c := range map[string]struct {
		replicas int
		do       func(*lab)
	}{
		"update":         {1, apply(shop("2", 1, ""))},
		"fewer replicas": {2, apply(shop("1", 1, ""))},
		"no replicas":    {1, apply(shop("1", 0, ""))},
		"restart": {1, func(l *lab) {
			_, err := l.m.RestartWorkload("shop", "web", l.now, "", "ops")
			must(l, err)
		}},
		"rollback": {1, func(l *lab) {
			_, err := l.m.RollbackBox("shop", 1, 0, "", "ops")
			must(l, err)
		}},
		"delete instance": {1, func(l *lab) {
			run, _, _ := l.split()
			_, err := l.m.ReplaceInstance(run[0], "", "ops")
			must(l, err)
		}},
		"drain": {1, func(l *lab) {
			all, _, _ := l.m.assignments()
			for _, a := range all {
				_, err := l.m.DrainNode(a.Node, "ops")
				must(l, err)
			}
		}},
		"migration": {1, func(l *lab) {
			all, _, _ := l.m.assignments()
			for id, a := range all {
				to := map[string]string{"a": "b", "b": "a"}[a.Node]
				_, err := l.m.MigrateInstance(id, to, "", "ops", l.now)
				must(l, err)
			}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			l := routedShop(t, c.replicas)
			if name == "rollback" { // needs a second revision
				l.ingress = true
				l.until(l.applyDoc(withIngress(shop("2", 1, ""))).ID, nil)
				l.ingress = false
			}
			before, _, _ := l.split()
			c.do(l)
			var old []string
			for i := 0; i < 5 && len(old) == 0; i++ {
				l.step()
				_, old, _ = l.split()
			}
			if len(old) != 1 || !slices.Contains(before, old[0]) {
				t.Fatalf("retiring %v of %v", old, before)
			}
			if l.routed(old[0]) {
				t.Error("still in the routes")
			}
			l.step()
			if _, still, stop := l.split(); len(still) != 1 || len(stop) != 0 {
				t.Fatalf("stopped before the ingress controller confirmed: retiring %v, stopping %v", still, stop)
			}
			l.ack()
			l.step()
			if run, still, _ := l.split(); len(still) != 0 || slices.Contains(run, old[0]) {
				t.Errorf("confirmed, but it still runs: %v %v", run, still)
			}
		})
	}
}

// Without a confirmation the rollout goes on after a while, and says so.
func TestStopWithoutConfirmation(t *testing.T) {
	l := routedShop(t, 1)
	op := l.applyDoc(withIngress(shop("2", 1, "")))
	l.step()
	l.step()
	_, old, _ := l.split()
	if len(old) != 1 {
		t.Fatalf("retiring %v", old)
	}
	began := l.now
	for _, still, _ := l.split(); len(still) == 1; _, still, _ = l.split() {
		if l.now.Sub(began) > time.Minute {
			t.Fatal("it waits forever")
		}
		l.step()
	}
	if waited := l.now.Sub(began); waited < IngressPatience-2*time.Second || waited > IngressPatience+4*time.Second {
		t.Errorf("waited %s", waited)
	}
	got, err := l.m.Operations.Get(op.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(got.Progress, func(p operation.Progress) bool {
		return strings.Contains(p.Message, old[0]) && strings.Contains(p.Message, "502")
	}) {
		t.Errorf("no warning in %+v", got.Progress)
	}
}

// An instance that no Ingress leads to stops at once.
func TestStopWithoutIngress(t *testing.T) {
	l := newLab(t, node("a", 8000))
	l.until(l.applyDoc(shop("1", 1, "")).ID, nil)
	l.ingress = false
	old, _, _ := l.split()
	l.applyDoc(shop("2", 1, ""))
	for range 3 {
		l.step()
		if _, retire, _ := l.split(); len(retire) > 0 {
			t.Fatalf("waits for an ingress controller: %v", retire)
		}
	}
	if run, _, _ := l.split(); slices.Contains(run, old[0]) {
		t.Errorf("%s still runs", old[0])
	}
}

// The firewall lets the ingress controller reach an instance until it has
// stopped using it, though names and NodePorts no longer lead there.
func TestRetiringStaysReachable(t *testing.T) {
	l := newLab(t, cluster.Node{Name: "a", SystemWorker: true, Allocatable: cluster.Resources{CPUMillis: 8000, MemBytes: 8 << 30}},
		node("b", 8000))
	l.until(l.applyDoc(strings.NewReplacer("shop", IngressBox, "name: web", "name: "+IngressWorkload, "workload: web", "workload: "+IngressWorkload).Replace(shop("1", 1, ""))).ID, nil)
	if op := l.until(l.applyDoc(withIngress(shop("1", 1, ""))).ID, nil); op.Phase != operation.Succeeded {
		t.Fatalf("%+v", op)
	}
	l.ingress = false
	l.applyDoc(withIngress(shop("2", 1, "")))
	l.step()
	l.step()
	_, old, _ := l.split()
	if len(old) != 1 {
		t.Fatalf("retiring %v", old)
	}
	reach := func() bool {
		p, err := l.m.NetworkPlan("b")
		if err != nil || p.Ingress == nil {
			t.Fatalf("%+v %v", p.Ingress, err)
		}
		return slices.Contains(p.Ingress.Backends, l.ips[old[0]]+":8080")
	}
	if !reach() {
		t.Error("the firewall shuts out the ingress controller while it still uses the instance")
	}
	l.ack()
	l.now = l.now.Add(2 * time.Second)
	if err := l.m.Reconcile(l.now); err != nil {
		t.Fatal(err)
	}
	if _, _, stop := l.split(); !slices.Equal(stop, old) {
		t.Fatalf("stopping %v, not %v", stop, old)
	}
	if !reach() {
		t.Error("cut off while it finishes its requests")
	}
	if p, _ := l.m.NetworkPlan("a"); !slices.Contains(p.Boxes["shop"], l.ips[old[0]]) {
		t.Error("shut out of its own Box while it finishes")
	}
	l.workers()
	if reach() {
		t.Error("still reachable after it stopped")
	}
}

// Without the Ingress in the desired state the firewall still lets an
// instance finish, but one that goes on running is closed.
func TestReachableWithoutIngress(t *testing.T) {
	for name, c := range map[string]struct {
		do   func(*lab)
		open bool
	}{
		"Ingress removed, same instance": {func(l *lab) { l.applyDoc(shop("1", 1, "")) }, false},
		"Ingress removed, new image":     {func(l *lab) { l.applyDoc(shop("2", 1, "")) }, true},
		"Box deleted": {func(l *lab) {
			if _, err := l.m.DeleteBox("shop", "", "ops"); err != nil {
				l.t.Fatal(err)
			}
		}, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			l := newLab(t, cluster.Node{Name: "a", SystemWorker: true, Allocatable: cluster.Resources{CPUMillis: 8000, MemBytes: 8 << 30}},
				node("b", 8000))
			l.until(l.applyDoc(strings.NewReplacer("shop", IngressBox, "name: web", "name: "+IngressWorkload, "workload: web", "workload: "+IngressWorkload).Replace(shop("1", 1, ""))).ID, nil)
			l.until(l.applyDoc(withIngress(shop("1", 1, ""))).ID, nil)
			all, _, _ := l.m.assignments()
			id := ""
			for i, a := range all {
				if a.Box == "shop" {
					id = i
				}
			}
			l.ingress = false
			c.do(l)
			l.step()
			l.step()
			p, err := l.m.NetworkPlan("b")
			if err != nil || p.Ingress == nil {
				t.Fatalf("%+v %v", p.Ingress, err)
			}
			if got := slices.Contains(p.Ingress.Backends, l.ips[id]+":8080"); got != c.open {
				t.Errorf("reachable: %v, want %v", got, c.open)
			}
		})
	}
}

// What retires is stopped also when no operation is left to do it.
func TestRetiringWithoutOperation(t *testing.T) {
	l := routedShop(t, 1)
	all, revs, _ := l.m.assignments()
	nodes, _, _ := l.m.nodeMap()
	for id, a := range all {
		if err := l.m.retire(a, revs[id], nodes, l.now); err != nil {
			t.Fatal(err)
		}
	}
	l.step()
	l.ack()
	l.step()
	if _, retire, _ := l.split(); len(retire) != 0 {
		t.Errorf("left behind: %v", retire)
	}
}

// With a volume there is one writer: the old instance stops first, and its
// replacement does not wait for the ingress controller either.
func TestStopWithVolumeBehindIngress(t *testing.T) {
	doc := func(tag string) string {
		return strings.Replace(withIngress(shop(tag, 1, "  volumes: [{name: data, mountPath: /data}]\n")), "members: [", "members: [{kind: Volume, name: data}, ", 1)
	}
	l := newLab(t, node("a", 8000, "data"))
	if op := l.until(l.applyDoc(doc("1")).ID, nil); op.Phase != operation.Succeeded {
		t.Fatalf("%+v", op)
	}
	l.ingress = false
	old, _, _ := l.split()
	l.applyDoc(doc("2"))
	for range 4 {
		l.step()
		run, retire, stop := l.split()
		if len(retire) > 0 || len(run)+len(stop) > 1 {
			t.Fatalf("running %v, retiring %v, stopping %v", run, retire, stop)
		}
	}
	if run, _, _ := l.split(); len(run) != 1 || run[0] == old[0] {
		t.Errorf("running %v, not a replacement of %v", run, old)
	}
}
