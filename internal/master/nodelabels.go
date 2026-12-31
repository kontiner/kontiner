package master

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/savana-id/kontiner/internal/cluster"
	"github.com/savana-id/kontiner/internal/manifest"
	"github.com/savana-id/kontiner/internal/volume"
)

// LabelNode sets and removes labels of a node. What runs there stays; new
// instances follow them.
func (m *Master) LabelNode(name string, set map[string]string, remove []string) (cluster.Node, error) {
	return m.changeNode(func() (cluster.Node, error) { return m.Nodes.SetLabels(name, set, remove) })
}

// checkSelectors refuses a new nodeSelector that no node meets: the rollout
// would only wait for one until its deadline. It also refuses one that the node
// of a volume of the workload does not meet: a rollout would stop the instance
// first, and find no node for the next one.
func (m *Master) checkSelectors(old, b *manifest.Bundle) error {
	was, now := selectors(old), selectors(b)
	var problems []string
	var nodes map[string]cluster.Node
	for _, key := range slices.Sorted(maps.Keys(now)) {
		sel := now[key]
		if len(sel) == 0 || maps.Equal(sel, was[key]) {
			continue
		}
		if nodes == nil {
			var err error
			if nodes, _, err = m.nodeMap(); err != nil {
				return err
			}
		}
		if !slices.ContainsFunc(slices.Collect(maps.Values(nodes)), func(n cluster.Node) bool { ok, _ := n.Matches(sel); return ok }) {
			var want []string
			for _, k := range slices.Sorted(maps.Keys(sel)) {
				want = append(want, k+"="+sel[k])
			}
			problems = append(problems, fmt.Sprintf("%s: nodeSelector: no node has %s (kt node label)", key, strings.Join(want, " and ")))
		}
	}
	for _, w := range b.Workloads {
		sel := w.Spec.NodeSelector
		if len(sel) == 0 || len(w.Spec.Volumes) == 0 || maps.Equal(sel, was["Workload "+w.Name]) {
			continue
		}
		for _, v := range w.Spec.Volumes {
			home, err := m.volumeHome(v.Name, nodes)
			if err != nil {
				return err
			}
			if n, ok := nodes[home]; ok {
				if ok, why := n.Matches(sel); !ok {
					problems = append(problems, fmt.Sprintf("Workload %s: nodeSelector: its volume %s is on %s, and this %s (kt node label %s KEY=VALUE)", w.Name, v.Name, home, why, home))
				}
			}
			for _, mb := range b.Members {
				if mb.Kind != "Volume" || mb.Name != v.Name || mb.Standby == "" {
					continue
				}
				if n, ok := nodes[mb.Standby]; ok {
					if ok, why := n.Matches(sel); !ok {
						problems = append(problems, fmt.Sprintf("Workload %s: nodeSelector: the standby copy of its volume %s is on %s, and this %s, so it could not go on there", w.Name, v.Name, mb.Standby, why))
					}
				}
			}
		}
	}
	if len(problems) > 0 {
		return &manifest.Error{Problems: problems}
	}
	return nil
}

func selectors(b *manifest.Bundle) map[string]map[string]string {
	out := map[string]map[string]string{}
	for _, w := range b.Workloads {
		out["Workload "+w.Name] = w.Spec.NodeSelector
	}
	for _, c := range b.CronJobs {
		out["CronJob "+c.Name] = c.Spec.Job.NodeSelector
	}
	return out
}

// volumeHome is the node that holds a volume, or "" while it does not exist.
func (m *Master) volumeHome(name string, nodes map[string]cluster.Node) (string, error) {
	o, ok, err := volume.LoadOwnership(m.KV, name)
	if err != nil {
		return "", err
	}
	if ok {
		return o.Owner, nil
	}
	for _, k := range slices.Sorted(maps.Keys(nodes)) {
		if nodes[k].HasVolume(name) {
			return k, nil
		}
	}
	return "", nil
}

// running counts the instances of w per node that are not to be replaced.
func running(box string, w manifest.Named[manifest.WorkloadSpec], all map[string]Assignment) map[string]int {
	n := map[string]int{}
	for _, a := range all {
		if a.Box == box && a.Workload == w.Name && !a.retiring() && !a.Replace && currentFor(a, w) {
			n[a.Node]++
		}
	}
	return n
}
