package master

import (
	"strings"
	"testing"
	"time"

	"github.com/savana-id/kontiner/internal/cluster"
	"github.com/savana-id/kontiner/internal/instance"
	"github.com/savana-id/kontiner/internal/vertical"
)

// use has every instance of web report the same use for some periods.
func (l *lab) use(periods int, cores float64, mem uint64, throttled float64) {
	l.t.Helper()
	for range periods {
		l.now = l.now.Add(usagePeriod)
		for _, a := range l.of("shop", "web") {
			c, b := cores, mem
			l.report(a, InstanceStatus{InstanceID: a.InstanceID, PlacementGeneration: a.PlacementGeneration, Phase: instance.PhaseReady, Ready: true,
				CPUCores: &c, WorkingSetBytes: &b, Throttled: throttled})
		}
		if err := l.m.ObserveUsage(l.now); err != nil {
			l.t.Fatal(err)
		}
	}
}

func (l *lab) recommendation() *ResourceAdvice {
	l.t.Helper()
	list, err := l.m.ListWorkloads()
	if err != nil || len(list) != 1 {
		l.t.Fatalf("%+v %v", list, err)
	}
	return list[0].Recommendation
}

// shop requests 500m and 64Mi, and sets no limits.
func TestRecommendations(t *testing.T) {
	l := newLab(t, node("a", 8000), node("b", 8000))
	l.until(l.apply("1", 2).ID, nil)
	if err := l.m.ObserveUsage(l.now); err != nil {
		t.Fatal(err)
	}
	l.use(40, 0.1, 100<<20, 0)
	if a := l.recommendation(); a != nil {
		t.Fatalf("after 20 hours: %+v", a)
	}
	l.use(10, 0.1, 100<<20, 0)
	a := l.recommendation()
	if a == nil || !a.Resize || a.Requests != (cluster.Resources{CPUMillis: 120, MemBytes: 120 << 20}) || a.Limits != (cluster.Resources{MemBytes: 120 << 20}) {
		t.Fatalf("after 25 hours: %+v", a)
	}

	// The history survives a restart of the master.
	l.m.Vertical = vertical.NewBoard()
	l.m.usageMeter.workloads = nil
	if err := l.m.ObserveUsage(l.now); err != nil {
		t.Fatal(err)
	}
	if b := l.recommendation(); b == nil || b.Requests != a.Requests {
		t.Fatalf("after a restart: %+v", b)
	}

	// Only 7 days count.
	l.use(7*48+1, 0.45, 55<<20, 0)
	if b := l.recommendation(); b == nil || b.Resize || b.Requests != (cluster.Resources{CPUMillis: 500, MemBytes: 64 << 20}) {
		t.Fatalf("a week later: %+v", b)
	}
	it, err := l.m.KV.Get("usage/shop/web")
	if err != nil || len(it.Value) > 20_000 {
		t.Errorf("a week of history is %d bytes, %v", len(it.Value), err)
	}

	op, err := l.m.DeleteBox("shop", "", "ops/ci")
	if err != nil {
		t.Fatal(err)
	}
	l.until(op.ID, nil)
	if err := l.m.ObserveUsage(l.now); err != nil {
		t.Fatal(err)
	}
	if left, _ := l.m.KV.List("usage/"); len(left) != 0 || len(l.m.Vertical.Statuses()) != 0 {
		t.Errorf("kept %v, %+v", left, l.m.Vertical.Statuses())
	}
}

// A kill or throttling asks for a higher limit once: not again after that was
// done.
func TestRecommendationFollowsTheLimits(t *testing.T) {
	l := newLab(t, node("a", 8000))
	limits := func(cpu, mem string) string {
		return strings.Replace(shop("1", 1, ""), "requests: {cpu: 500m, memory: 64Mi}", "requests: {cpu: 500m, memory: 64Mi}, limits: {cpu: "+cpu+", memory: "+mem+"}", 1)
	}
	l.until(l.applyDoc(limits("500m", "64Mi")).ID, nil)
	if err := l.m.ObserveUsage(l.now); err != nil {
		t.Fatal(err)
	}
	l.use(49, 0.45, 60<<20, 0.5)
	l.now = l.now.Add(time.Minute)
	l.report(l.of("shop", "web")[0], killed(l.of("shop", "web")[0], true))
	l.settle()
	for len(l.of("shop", "web")) == 0 {
		l.step()
	}
	l.use(1, 0.45, 60<<20, 0.5)
	a := l.recommendation()
	if a == nil || !a.Resize || a.Limits != (cluster.Resources{CPUMillis: 750, MemBytes: 96 << 20}) {
		t.Fatalf("throttled and killed: %+v", a)
	}
	l.settle()
	l.until(l.applyDoc(limits("750m", "96Mi")).ID, nil)
	if err := l.m.ObserveUsage(l.now); err != nil {
		t.Fatal(err)
	}
	if a := l.recommendation(); a == nil || a.Limits != (cluster.Resources{CPUMillis: 750, MemBytes: 96 << 20}) {
		t.Fatalf("after the limits were raised: %+v", a)
	}
}

// Without the working set nothing is known about memory, so nothing is
// recommended.
func TestNoRecommendationFromOlderWorkers(t *testing.T) {
	l := newLab(t, node("a", 8000))
	l.until(l.apply("1", 1).ID, nil)
	busy := 0.1
	l.cores = &busy
	for range 60 {
		l.now = l.now.Add(usagePeriod)
		l.workers()
		if err := l.m.ObserveUsage(l.now); err != nil {
			t.Fatal(err)
		}
	}
	if a := l.recommendation(); a != nil {
		t.Errorf("%+v", a)
	}
}
