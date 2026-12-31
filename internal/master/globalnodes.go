package master

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/savana-id/kontiner/internal/cluster"
	"github.com/savana-id/kontiner/internal/manifest"
	"github.com/savana-id/kontiner/internal/operation"
	"github.com/savana-id/kontiner/internal/scheduler"
	"github.com/savana-id/kontiner/internal/store"
)

// GlobalCaller is who the operations are recorded as that follow the nodes for
// the workloads with mode global.
const GlobalCaller = "kontiner:controller/global"

// globalNodes is where the instances of a workload with mode global belong.
type globalNodes struct {
	want    map[string]bool   // the nodes that are to have one
	silent  int               // those of want that do not report: nothing waits for them
	held    map[string]bool   // cordoned nodes that keep one of an older revision
	without map[string]string // the nodes for the workload that get none, and why
	paused  bool              // a node of without is only cordoned, draining, or fenced
	behind  bool              // a node that can take one has none, or an older one
}

// globalNodes decides that. A node that has a current instance keeps it, also
// when it is cordoned or its labels changed. Any other needs the labels, and
// room unless it has an older instance.
func (m *Master) globalNodes(rec BoxRecord, w manifest.Named[manifest.WorkloadSpec], list []cluster.Node,
	all map[string]Assignment, silent map[string]bool, now time.Time) (globalNodes, error) {

	g := globalNodes{want: map[string]bool{}, held: map[string]bool{}, without: map[string]string{}}
	req, err := request(w.Spec)
	if err != nil {
		return g, err
	}
	req.Now, req.HeartbeatGrace = now, HeartbeatGrace
	placeFor(&req, rec.Name, list)
	current, older := map[string]bool{}, map[string]bool{}
	for _, a := range all {
		if a.Box != rec.Name || a.Workload != w.Name || a.Job != "" || a.retiring() {
			continue
		}
		if rec.upToDate(a, w) {
			current[a.Node] = true
		} else if a.APIAccess == rec.apiAccessFor(w.Name) {
			older[a.Node] = true
		}
	}
	for _, n := range withAllocations(list, all) {
		if !belongs(req, n) {
			continue
		}
		matches, _ := n.Matches(w.Spec.NodeSelector)
		fits, why := scheduler.Fit(n, req)
		g.paused = g.paused || matches && !n.Schedulable()
		switch {
		case evicting(n):
			g.without[n.Name] = why
		case current[n.Name]:
			g.want[n.Name] = true
		case !matches:
			g.without[n.Name] = why
		case older[n.Name] && n.Cordoned:
			g.held[n.Name] = true
		case older[n.Name] || fits:
			g.want[n.Name] = true
			g.behind = g.behind || !silent[n.Name]
		default:
			g.without[n.Name] = why
		}
		if g.want[n.Name] && silent[n.Name] {
			g.silent++
		}
	}
	return g, nil
}

// upToDate reports whether a is an instance of w as rec has it.
func (r BoxRecord) upToDate(a Assignment, w manifest.Named[manifest.WorkloadSpec]) bool {
	return currentFor(a, w) && !a.Replace && a.APIAccess == r.apiAccessFor(w.Name)
}

// note says what a reader of "2/2 ready" would miss.
func (g globalNodes) note(w manifest.WorkloadSpec, nodes map[string]cluster.Node) string {
	var out string
	if len(g.held) > 0 {
		out += "; not updated while cordoned: " + strings.Join(slices.Sorted(maps.Keys(g.held)), ", ")
	}
	if g.silent > 0 {
		out += fmt.Sprintf("; %d more on a node that does not report", g.silent)
	}
	for _, name := range slices.Sorted(maps.Keys(g.without)) {
		if ok, _ := nodes[name].Matches(w.NodeSelector); ok { // else it is not meant to have one
			out += fmt.Sprintf("; none on %s: %s", name, g.without[name])
		}
	}
	return out
}

// placeGlobal keeps req to one instance on each node. By default the new one
// may start beside the old one, as in any update; with maxSurge 0 the old one
// must be gone first. Nodes that have none come first.
func placeGlobal(req *scheduler.Request, box string, w manifest.Named[manifest.WorkloadSpec], all map[string]Assignment) {
	req.OnePerNode, req.Taken, req.Running = true, map[string]bool{}, map[string]int{}
	for _, a := range all {
		if a.Box != box || a.Workload != w.Name || a.Job != "" {
			continue
		}
		if w.Spec.Rollout.Surge() == 0 || !a.retiring() && !a.Replace && currentFor(a, w) {
			req.Taken[a.Node] = true
		}
		req.Running[a.Node]++
	}
}

// withGlobalCounts returns b with, as the replicas of each workload with mode
// global, the number of nodes that are to have an instance now. Status, limits,
// and metrics read it there. A rollout does not: it looks at the nodes.
func (m *Master) withGlobalCounts(rec BoxRecord, b *manifest.Bundle) (*manifest.Bundle, error) {
	if !slices.ContainsFunc(b.Workloads, func(w manifest.Named[manifest.WorkloadSpec]) bool { return w.Spec.Global() }) {
		return b, nil
	}
	all, _, err := m.assignments()
	if err != nil {
		return nil, err
	}
	nodes, list, err := m.nodeMap()
	if err != nil {
		return nil, err
	}
	rec.Bundle = *b
	out := *b
	out.Workloads = slices.Clone(b.Workloads)
	for i, w := range out.Workloads {
		if !w.Spec.Global() {
			continue
		}
		g, err := m.globalNodes(rec, w, list, all, m.silentNodes(nodes), m.wallTime())
		if err != nil {
			return nil, err
		}
		out.Workloads[i].Spec.Replicas = len(g.want)
	}
	return &out, nil
}

func (m *Master) wallTime() time.Time {
	if m.clock != nil {
		return m.clock()
	}
	return time.Now()
}

// followNodes applies a Box again when the nodes for one of its workloads with
// mode global changed: one joined, was uncordoned or labelled, reports again,
// or has room now. Like a repair it leaves a Box alone whose desired revision
// did not succeed, and waits longer each time in a row.
func (m *Master) followNodes(now time.Time) error {
	records, err := m.KV.List("boxes/")
	if err != nil {
		return err
	}
	var boxes []BoxRecord
	for _, key := range slices.Sorted(maps.Keys(records)) {
		var rec BoxRecord
		if err := json.Unmarshal(records[key].Value, &rec); err != nil {
			return fmt.Errorf("%s: %w", key, err)
		}
		if slices.ContainsFunc(rec.Bundle.Workloads, func(w manifest.Named[manifest.WorkloadSpec]) bool { return w.Spec.Global() }) {
			boxes = append(boxes, rec)
		}
	}
	if len(boxes) == 0 {
		return nil
	}
	all, _, err := m.assignments()
	if err != nil {
		return err
	}
	nodes, list, err := m.nodeMap()
	if err != nil {
		return err
	}
	silent := m.silentNodes(nodes)
	var ops []operation.Operation
	var errs []error
	for _, rec := range boxes {
		changed := false
		for _, w := range rec.Bundle.Workloads {
			if !w.Spec.Global() {
				continue
			}
			g, err := m.globalNodes(rec, w, list, all, silent, now)
			if err != nil {
				errs = append(errs, err)
				continue
			}
			changed = changed || g.behind || len(g.want) != w.Spec.Replicas
		}
		if !changed {
			continue
		}
		st, err := m.BoxState(rec.Name)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if rec.Revision == 0 || st.LastSucceededRevision != rec.Revision {
			continue
		}
		if ops == nil {
			if ops, err = m.Operations.List(); err != nil {
				return err
			}
		}
		var h []operation.Operation
		for _, op := range ops {
			if op.Target == boxTarget(rec.Name) {
				h = append(h, op)
			}
		}
		sort.Slice(h, func(i, j int) bool { return h[i].CreatedAt.After(h[j].CreatedAt) })
		if len(h) > 0 && (!h[0].Phase.Terminal() || now.Sub(h[0].UpdatedAt) < repairWait(h)) {
			continue
		}
		b := rec.Bundle
		_, err = m.applyBox(&b, "", GlobalCaller, false, origin{action: ActionChange})
		if err != nil && !errors.Is(err, operation.ErrTargetBusy) && !errors.Is(err, store.ErrNotFound) {
			log.Printf("box %s: following the nodes: %v", rec.Name, err)
		}
	}
	return errors.Join(errs...)
}
