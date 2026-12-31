package master

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/savana-id/kontiner/internal/cluster"
	"github.com/savana-id/kontiner/internal/instance"
	"github.com/savana-id/kontiner/internal/operation"
)

const traefikBox = `apiVersion: kontiner.io/v1alpha1
kind: Box
metadata: {name: traefik}
spec: {members: [{kind: Workload, name: traefik}, {kind: Service, name: web}]}
---
apiVersion: kontiner.io/v1alpha1
kind: Workload
metadata: {name: traefik}
spec:
  image: registry.lab.example/traefik:1
  replicas: 1
  scaling: {mode: manual}
  rollout: {maxSurge: 1, maxUnavailable: 0}
  resources: {requests: {cpu: 100m, memory: 64Mi}}
---
apiVersion: kontiner.io/v1alpha1
kind: Service
metadata: {name: web}
spec: {workload: traefik, protocol: tcp, port: 8000, targetPort: 8000, type: HostPort, hostPort: 80}
`

// ingressLab has the dedicated worker and three others, and Traefik.
func ingressLab(t *testing.T) *lab {
	t.Helper()
	sys := node(cluster.SystemWorkerName, 4000)
	sys.SystemWorker = true
	l := newLab(t, sys, node("a", 4000), node("b", 4000), node("c", 4000))
	l.succeed(traefikBox)
	return l
}

func (l *lab) settleSteps(n int) {
	for i := 0; i < n; i++ {
		l.step()
	}
}

// traefiks are the nodes with an ingress controller that is not to stop.
func (l *lab) traefiks() string {
	var out []string
	for _, n := range []string{cluster.SystemWorkerName, "a", "b", "c"} {
		for _, a := range l.live()[n] {
			if a.Box == IngressBox {
				out = append(out, n)
			}
		}
	}
	return strings.Join(out, " ")
}

func (l *lab) wantTraefiks(when, want string) {
	l.t.Helper()
	l.settleSteps(12)
	if got := l.traefiks(); got != want {
		l.t.Errorf("%s: Traefik on %q, want %q", when, got, want)
	}
	ops, err := l.m.Operations.List()
	if err != nil {
		l.t.Fatal(err)
	}
	for _, op := range ops {
		if op.Phase != operation.Succeeded {
			l.t.Errorf("%s: operation by %s is %s: %s", when, op.Caller, op.Phase, op.Reason)
		}
	}
}

func TestIngressNodes(t *testing.T) {
	l := ingressLab(t)
	sys := cluster.SystemWorkerName
	l.wantTraefiks("at first", sys)
	set := func(name string, on bool) {
		t.Helper()
		if _, err := l.m.SetIngressNode(name, on, "ops/alice"); err != nil {
			t.Fatal(err)
		}
	}
	set("a", true)
	l.wantTraefiks("a marked", sys+" a")
	set("b", true)
	l.wantTraefiks("b marked", sys+" a b")

	// Applications still use a marked node, and system Boxes do not.
	l.succeed(shop("1", 3, ""))
	if len(l.of("shop", "web")) != 3 || len(l.live()["a"]) != 2 {
		t.Errorf("a has %d instances, want Traefik and one of the shop", len(l.live()["a"]))
	}

	// Each node opens its ports for its own Traefik alone.
	for _, name := range []string{sys, "a", "c"} {
		p, err := l.m.NetworkPlan(name)
		if err != nil {
			t.Fatal(err)
		}
		if name == "c" {
			if len(p.HostPorts) != 0 {
				t.Errorf("c opens %v", p.HostPorts)
			}
			continue
		}
		if len(p.HostPorts) != 1 || len(p.HostPorts[0].Endpoints) != 1 {
			t.Fatalf("%s opens %+v", name, p.HostPorts)
		}
		for _, a := range l.live()[name] {
			if a.Box == IngressBox && !strings.HasPrefix(p.HostPorts[0].Endpoints[0], a.Status.IP+":") {
				t.Errorf("%s leads to %v, its own is %s", name, p.HostPorts[0].Endpoints, a.Status.IP)
			}
		}
	}

	if _, err := l.m.DrainNode("a", "ops/alice"); err != nil {
		t.Fatal(err)
	}
	l.wantTraefiks("a drained", sys+" b")
	if _, err := l.m.UncordonNode("a"); err != nil {
		t.Fatal(err)
	}
	l.wantTraefiks("a back", sys+" a b")
	if _, err := l.m.CordonNode("a"); err != nil {
		t.Fatal(err)
	}
	l.wantTraefiks("a cordoned", sys+" a b")
	if _, err := l.m.UncordonNode("a"); err != nil {
		t.Fatal(err)
	}
	if _, err := l.m.FenceNode("b", l.now, "ops/alice"); err != nil {
		t.Fatal(err)
	}
	l.wantTraefiks("b fenced", sys+" a")
	set("a", false)
	l.wantTraefiks("a not marked any more", sys)
	if _, err := l.m.SetIngressNode(sys, false, "ops/alice"); !errors.Is(err, ErrIngressNode) {
		t.Errorf("dedicated worker: %v", err)
	}
}

// An update starts the new Traefik beside the old one: no node goes without.
func TestIngressUpdatesInTurn(t *testing.T) {
	l := ingressLab(t)
	if _, err := l.m.SetIngressNode("a", true, "ops/alice"); err != nil {
		t.Fatal(err)
	}
	l.settleSteps(12)
	doc := strings.NewReplacer("traefik:1", "traefik:2", "replicas: 1", "replicas: 2").Replace(traefikBox)
	op := l.until(l.applyDoc(doc).ID, func() {
		for _, name := range []string{cluster.SystemWorkerName, "a"} {
			p, err := l.m.NetworkPlan(name)
			if err != nil {
				t.Fatal(err)
			}
			if len(p.HostPorts) != 1 || len(p.HostPorts[0].Endpoints) == 0 {
				t.Errorf("%s has no Traefik: %+v", name, p.HostPorts)
			}
		}
	})
	if op.Phase != operation.Succeeded || l.traefiks() != cluster.SystemWorkerName+" a" {
		t.Errorf("%s %s: on %q", op.Phase, op.Reason, l.traefiks())
	}
}

// Without a dedicated worker, Traefik runs anywhere until a node is marked.
func TestIngressNodesWithoutDedicatedWorker(t *testing.T) {
	l := newLab(t, node("a", 1000), node("b", 4000))
	l.succeed(traefikBox)
	l.wantTraefiks("at first", "b")
	if _, err := l.m.SetIngressNode("a", true, "ops/alice"); err != nil {
		t.Fatal(err)
	}
	l.wantTraefiks("a marked", "a")
	if _, err := l.m.SetIngressNode("b", true, "ops/alice"); err != nil {
		t.Fatal(err)
	}
	l.wantTraefiks("b marked", "a b")
}

// Routes count as applied once every Traefik in use has them.
func TestEveryIngressControllerConfirms(t *testing.T) {
	l := ingressLab(t)
	if _, err := l.m.SetIngressNode("a", true, "ops/alice"); err != nil {
		t.Fatal(err)
	}
	l.settleSteps(12)
	l.ingress = false
	l.m.started, l.m.clock = l.now.Add(-time.Hour), func() time.Time { return l.now }
	sys := cluster.SystemWorkerName
	on := func(name string) Assignment {
		for _, a := range l.live()[name] {
			if a.Box == IngressBox {
				return a
			}
		}
		t.Fatalf("no Traefik on %s", name)
		return Assignment{}
	}
	if err := l.m.KV.Delete(ingressAcksKey, -1); err != nil {
		t.Fatal(err)
	}
	// What an earlier version recorded, and a table with some generations.
	c, rev, err := l.m.ingressConfig()
	if err != nil {
		t.Fatal(err)
	}
	c.Generation = 9
	putJSON(t, l.m, ingressConfigKey, c, rev)
	putJSON(t, l.m, ingressAckKey, 5, 0)
	want := func(when string, gen uint64) {
		t.Helper()
		if got, err := l.m.ingressAck(); err != nil || got != gen {
			t.Errorf("%s: %d %v, want %d", when, got, err, gen)
		}
	}
	ack := func(name, instance string, gen uint64) {
		t.Helper()
		if _, err := l.m.AckIngress(name, instance, gen); err != nil {
			t.Fatal(err)
		}
	}
	want("after an upgrade", 5)
	ack(sys, on(sys).InstanceID, 7)
	want("one confirmed", 5)
	ack("a", "", 8) // an agent that does not say which instance
	want("both confirmed", 7)
	ack(sys, on(sys).InstanceID, 6)
	want("an older one again", 7)
	ack(sys, on(sys).InstanceID, 9)
	want("the other is behind", 8)
	ack("a", "traefik-traefik-before", 9)
	want("only the one before this instance confirmed", 0)
	ack("a", on("a").InstanceID, 8)
	want("this instance confirmed", 8)

	// One that is not ready, or whose node is silent, holds nothing up.
	a := on("a")
	l.set(a, instance.PhaseRunning, false, "readiness check failed")
	want("a not ready", 9)
	l.set(a, instance.PhaseReady, true, "")
	want("a ready", 8)
	l.silent["a"] = true
	l.now = l.now.Add(HeartbeatGrace + time.Second)
	l.workers()
	want("a silent", 9)
}

func putJSON(t *testing.T, m *Master, key string, v any, rev int64) {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.KV.Put(key, raw, rev); err != nil {
		t.Fatal(err)
	}
}
