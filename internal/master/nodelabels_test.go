package master

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/savana-id/kontiner/internal/cluster"
	"github.com/savana-id/kontiner/internal/operation"
	"github.com/savana-id/kontiner/internal/store"
)

func (l *lab) label(node string, set map[string]string, remove ...string) {
	l.t.Helper()
	if _, err := l.m.LabelNode(node, set, remove); err != nil {
		l.t.Fatal(err)
	}
}

func TestLabelNode(t *testing.T) {
	l := newLab(t, node("a", 4000))
	l.label("a", map[string]string{"disk": "ssd", "zone": "1"})
	l.label("a", map[string]string{"disk": "hdd", "gpu": ""}, "zone", "none")
	if n, err := l.m.Nodes.Get("a"); err != nil || fmt.Sprint(n.Labels) != "map[disk:hdd gpu:]" {
		t.Errorf("%v %v", n.Labels, err)
	}
	many := map[string]string{}
	for i := range cluster.MaxLabels {
		many[fmt.Sprint("k", i)] = "v"
	}
	for _, bad := range []map[string]string{{"": "x"}, {"-a": "x"}, {"a b": "x"}, {"a": "x y"}, {"a": strings.Repeat("x", 64)}, many} {
		if _, err := l.m.LabelNode("a", bad, nil); !errors.Is(err, cluster.ErrLabel) {
			t.Errorf("%v: %v", bad, err)
		}
	}
	if _, err := l.m.LabelNode("a", map[string]string{"x": "1"}, []string{"x"}); !errors.Is(err, cluster.ErrLabel) {
		t.Errorf("set and removed: %v", err)
	}
	if _, err := l.m.LabelNode("nope", nil, nil); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("no such node: %v", err)
	}
}

func TestNodeSelector(t *testing.T) {
	l := newLab(t, node("a", 9000), node("b", 4000), node("c", 4000))
	ssd := map[string]string{"disk": "ssd"}
	sel := "  nodeSelector: {disk: ssd}\n"
	l.refused(shop("1", 2, sel), "Workload web: nodeSelector: no node has disk=ssd")
	l.label("b", ssd)
	l.succeed(shop("1", 2, sel))
	if l.on("b") != 2 {
		t.Errorf("%d on b, want 2", l.on("b"))
	}
	// Losing the label moves nothing by itself.
	l.label("b", nil, "disk")
	if op := l.until(l.applyDoc(shop("1", 9, sel)).ID, nil); op.Phase != operation.Failed || !strings.Contains(op.Reason, "a: node has no label disk=ssd") {
		t.Fatalf("no node has it any more: %s %s", op.Phase, op.Reason)
	}
	l.label("c", ssd)
	ids := fmt.Sprint(l.ids())
	l.settleSteps(5)
	if got := fmt.Sprint(l.ids()); got != ids {
		t.Errorf("instances changed: %s, before %s", got, ids)
	}
	// The next instances follow it.
	l.succeed(shop("2", 2, sel))
	if l.on("c") != 2 {
		t.Errorf("%d on c, want 2", l.on("c"))
	}
}

func TestNodePreferenceReplacesNothing(t *testing.T) {
	l := newLab(t, node("a", 9000), node("b", 1000))
	l.label("b", map[string]string{"disk": "ssd"})
	l.succeed(shop("1", 1, ""))
	ids := fmt.Sprint(l.ids())
	l.succeed(shop("1", 1, "  nodePreference: {disk: ssd}\n"))
	if got := fmt.Sprint(l.ids()); got != ids {
		t.Errorf("the preference replaced the instance")
	}
	l.succeed(shop("1", 4, "  nodePreference: {disk: ssd}\n"))
	if l.on("b") != 2 || l.on("a") != 2 {
		t.Errorf("%d on a and %d on b, want 2 and 2, as b has room for 2", l.on("a"), l.on("b"))
	}
}

func TestSpreadCountsRunningReplicas(t *testing.T) {
	l := newLab(t, node("a", 9000), node("b", 4000))
	l.succeed(shop("1", 1, "")) // on a, which has more room
	l.succeed(shop("1", 2, "")) // one more, placed alone
	if l.on("a") != 1 || l.on("b") != 1 {
		t.Errorf("%d on a and %d on b", l.on("a"), l.on("b"))
	}
	// An update places one at a time, and those of the old revision go.
	l.succeed(shop("2", 4, ""))
	if l.on("a") != 2 || l.on("b") != 2 {
		t.Errorf("after an update %d on a and %d on b", l.on("a"), l.on("b"))
	}
}

func TestNodeSelectorWithVolume(t *testing.T) {
	sel := func(doc string) string {
		return strings.Replace(doc, "  replicas: 1\n", "  replicas: 1\n  nodeSelector: {disk: ssd}\n", 1)
	}
	l := newLab(t, node("a", 8000), node("b", 4000), node("c", 4000))
	l.label("b", map[string]string{"disk": "ssd"})
	l.refused(sel(withStandby("1", "a")), "the standby copy of its volume data is on a")
	l.succeed(sel(stateful("1", ""))) // a new volume goes where the workload fits
	if on := l.of("db", "pg")[0].Node; on != "b" {
		t.Fatalf("on %s, want b", on)
	}

	l = newLab(t, node("a", 8000), node("b", 4000))
	l.label("b", map[string]string{"disk": "ssd"})
	l.succeed(stateful("1", ""))
	id := l.of("db", "pg")[0].InstanceID
	l.refused(sel(stateful("1", "")), "its volume data is on a, and this node has no label disk=ssd")
	if got := l.of("db", "pg"); len(got) != 1 || got[0].InstanceID != id || got[0].retiring() {
		t.Errorf("the refused selector touched the instance: %+v", got)
	}
	l.label("a", map[string]string{"disk": "ssd"})
	l.succeed(sel(stateful("1", "")))
	// A repair of what is recorded is not refused when the label goes.
	l.label("a", nil, "disk")
	l.applyDoc(sel(stateful("1", "")))
}
