package master

import (
	"strings"
	"testing"
	"time"

	"github.com/savana-id/kontiner/internal/operation"
)

// lostLab runs doc on the nodes, and lets the master judge silent nodes by
// the lab's clock.
func lostLab(t *testing.T, doc string, cpu ...int64) *lab {
	t.Helper()
	l := newLab(t)
	for i, c := range cpu {
		n := node(string(rune('a'+i)), c)
		n.Arch, n.LastHeartbeat = "amd64", l.now
		if err := l.m.Nodes.Register(n); err != nil {
			t.Fatal(err)
		}
	}
	l.m.started, l.m.clock = l.now.Add(-time.Hour), func() time.Time { return l.now }
	if op := l.until(l.applyDoc(doc).ID, nil); op.Phase != operation.Succeeded {
		t.Fatalf("apply: %s %s", op.Phase, op.Reason)
	}
	return l
}

func (l *lab) steps(d time.Duration) {
	l.t.Helper()
	for end := l.now.Add(d); l.now.Before(end); {
		l.step()
	}
}

// on counts the instances of each node that are not to stop.
func (l *lab) on(node string) int { return len(l.live()[node]) }

func (l *lab) repairs() (n int, last operation.Operation) {
	ops, err := l.m.Operations.List()
	if err != nil {
		l.t.Fatal(err)
	}
	for _, op := range ops {
		if op.Caller != RepairCaller {
			continue
		}
		if n++; last.ID == "" || op.CreatedAt.After(last.CreatedAt) {
			last = op
		}
	}
	return n, last
}

func TestLostInstancesAreReplaced(t *testing.T) {
	l := lostLab(t, shop("1", 6, ""), 4000, 4000)
	if l.on("a") != 3 || l.on("b") != 3 {
		t.Fatalf("placed %d and %d, want 3 and 3", l.on("a"), l.on("b"))
	}
	l.silent["b"] = true
	l.steps(HeartbeatGrace - 2*time.Second)
	if n, _ := l.repairs(); n != 0 || l.on("a") != 3 {
		t.Fatalf("within the grace period: %d repairs, %d on a", n, l.on("a"))
	}
	l.steps(14 * time.Second)
	if n, op := l.repairs(); n != 1 || op.Phase != operation.Succeeded {
		t.Fatalf("%d repairs, last %s: %s", n, op.Phase, op.Reason)
	}
	if all := l.boxInstances("shop"); all != 6 || l.on("a") != 6 {
		t.Fatalf("%d instances, %d on a, want all 6 there", all, l.on("a"))
	}
	// The node is not fenced: it takes instances again once it reports.
	l.silent["b"] = false
	l.steps(time.Minute)
	if n, _ := l.repairs(); n != 1 || l.on("a") != 6 || l.on("b") != 0 {
		t.Errorf("after the return: %d repairs, %d on a, %d on b", n, l.on("a"), l.on("b"))
	}
}

// The lost copy stays in use until its replacement is ready, and stays for
// good if the node reports before that.
func TestLostInstanceServesUntilReplaced(t *testing.T) {
	l := lostLab(t, shop("1", 1, ""), 4000, 4000)
	home := "a"
	if l.on("b") == 1 {
		home = "b"
	}
	old := l.live()[home][0].InstanceID
	l.silent[home], l.behave["1"] = true, "slow"
	l.steps(HeartbeatGrace + 20*time.Second)
	if as := l.live()[home]; len(as) != 1 || l.boxInstances("shop") != 2 {
		t.Fatalf("%d on the silent node, %d in all, want 1 and 2", len(as), l.boxInstances("shop"))
	}
	l.behave["1"], l.silent[home] = "", false
	l.steps(20 * time.Second)
	if as := l.of("shop", "web"); len(as) != 1 {
		t.Errorf("%d instances after the return, want 1 (the old was %s)", len(as), old)
	}
	if _, op := l.repairs(); op.Phase != operation.Succeeded {
		t.Errorf("repair: %s %s", op.Phase, op.Reason)
	}
}

func TestLostInstancesThatStay(t *testing.T) {
	volume := strings.NewReplacer("{kind: Service, name: web}]", "{kind: Service, name: web}, {kind: Volume, name: data}]").
		Replace(shop("1", 1, "  volumes: [{name: data, mountPath: /d}]\n"))
	for name, doc := range map[string]string{
		"whenNodeLost: wait": shop("1", 1, "  whenNodeLost: wait\n"),
		"volumes":            volume,
	} {
		t.Run(name, func(t *testing.T) {
			l := lostLab(t, doc, 4000, 4000)
			before := l.ids()
			for _, n := range []string{"a", "b"} {
				l.silent[n] = l.on(n) > 0
			}
			l.steps(5 * time.Minute)
			if n, _ := l.repairs(); n != 0 || strings.Join(l.ids(), " ") != strings.Join(before, " ") {
				t.Errorf("%d repairs, instances %v, were %v", n, l.ids(), before)
			}
			// Also when it was told to stop: it may still run.
			for _, a := range l.of("shop", "web") {
				it, err := l.m.KV.Get(assignKey(a.InstanceID))
				if err != nil {
					t.Fatal(err)
				}
				if err := l.m.stop(a, it.Revision); err != nil {
					t.Fatal(err)
				}
			}
			l.steps(10 * time.Second)
			if got := l.boxInstances("shop"); got != 1 {
				t.Errorf("%d records after the stop, want the old one", got)
			}
		})
	}
}

// No operation blocks the Box while nothing can be placed. With room for some,
// those are placed, and the surplus goes when the node is back.
func TestLostInstancesWithoutRoom(t *testing.T) {
	l := lostLab(t, shop("1", 4, ""), 1000, 1000)
	l.silent["b"] = true
	l.steps(3 * time.Minute)
	if n, _ := l.repairs(); n != 0 || l.boxInstances("shop") != 4 {
		t.Fatalf("no room: %d repairs, %d instances", n, l.boxInstances("shop"))
	}
	c := node("c", 500)
	c.Arch, c.LastHeartbeat = "amd64", l.now
	if err := l.m.Nodes.Register(c); err != nil {
		t.Fatal(err)
	}
	l.steps(20 * time.Second)
	n, op := l.repairs()
	if n != 1 || op.Phase != operation.Failed || !strings.Contains(op.Reason, "unschedulable") || l.on("c") != 1 {
		t.Fatalf("room for one: %d repairs, last %s %q, %d on c", n, op.Phase, op.Reason, l.on("c"))
	}
	l.silent["b"] = false
	l.steps(RepairBackoff + 20*time.Second)
	if got := l.boxInstances("shop"); got != 4 {
		t.Errorf("%d instances after the return, want 4", got)
	}
	if n, op := l.repairs(); n != 2 || op.Phase != operation.Succeeded {
		t.Errorf("after the return: %d repairs, last %s %s", n, op.Phase, op.Reason)
	}
}

// A new revision does not wait for instances that nobody can stop.
func TestApplyWhileNodeSilent(t *testing.T) {
	l := lostLab(t, shop("1", 2, ""), 4000, 4000)
	l.silent["b"] = true
	l.steps(HeartbeatGrace - 4*time.Second)
	id := l.apply("2", 2).ID
	if op := l.until(id, nil); op.Phase != operation.Succeeded {
		t.Fatalf("apply: %s %s", op.Phase, op.Reason)
	}
	l.steps(10 * time.Second)
	if l.on("a") != 2 || l.boxInstances("shop") != 2 {
		t.Errorf("%d on a, %d in all, want 2 and 2", l.on("a"), l.boxInstances("shop"))
	}
}

// After its start the master waits for the workers before it judges them.
func TestNoReplacementRightAfterStart(t *testing.T) {
	l := lostLab(t, shop("1", 2, ""), 4000, 4000)
	l.silent["b"] = true
	l.now = l.now.Add(2 * time.Minute) // the master was down
	l.m.started = l.now
	l.steps(HeartbeatGrace - 2*time.Second)
	if n, _ := l.repairs(); n != 0 {
		t.Errorf("%d repairs", n)
	}
	l.steps(10 * time.Second)
	if n, _ := l.repairs(); n != 1 {
		t.Errorf("%d repairs, want 1", n)
	}
}

// Nor does it give up on an operation because all workers seem to be gone.
func TestPlacementRightAfterStart(t *testing.T) {
	for _, back := range []bool{true, false} {
		l := lostLab(t, shop("1", 1, ""), 4000, 4000)
		l.silent["a"], l.silent["b"] = true, true
		l.now = l.now.Add(2 * time.Minute) // the master was down
		l.m.started = l.now
		id := l.apply("2", 3).ID
		l.steps(HeartbeatGrace / 2)
		if op, err := l.m.Operations.Get(id); err != nil || op.Phase.Terminal() {
			t.Fatalf("before a worker could report: %s %s %v", op.Phase, op.Reason, err)
		}
		want := operation.Failed
		if back {
			l.silent["a"], l.silent["b"] = false, false
			want = operation.Succeeded
		}
		if op := l.until(id, nil); op.Phase != want {
			t.Errorf("workers back %v: %s %s", back, op.Phase, op.Reason)
		}
	}
}
