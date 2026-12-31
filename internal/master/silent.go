package master

import (
	"time"

	"github.com/savana-id/kontiner/internal/cluster"
)

// silentNodes are the nodes whose last heartbeat is older than
// HeartbeatGrace. For that long after the master started there are none: no
// worker could report while it was down, so old heartbeats say nothing yet.
func (m *Master) silentNodes(nodes map[string]cluster.Node) map[string]bool {
	now := time.Now()
	if m.clock != nil {
		now = m.clock()
	}
	if now.Sub(m.started) <= HeartbeatGrace {
		return nil
	}
	silent := map[string]bool{}
	for name, n := range nodes {
		if n.Unhealthy(now, HeartbeatGrace) {
			silent[name] = true
		}
	}
	return silent
}

// unheard reports whether this master began so recently that a node may only
// seem silent: its last heartbeat went to the master before. That there is no
// room is not final then.
func (m *Master) unheard(nodes []cluster.Node, now time.Time) bool {
	if now.Sub(m.started) > HeartbeatGrace {
		return false
	}
	for _, n := range nodes {
		if n.LastHeartbeat.Before(m.started) && n.Unhealthy(now, HeartbeatGrace) {
			return true
		}
	}
	return false
}

// withdrawn are the IDs of the instances that get no new traffic because
// their node went silent: their last status still says ready, but the node
// may be gone, or running and only cut off from the master.
//
// An instance stays in use while no instance of its workload is ready on a
// node that reports: an address that may work is better than none.
func (m *Master) withdrawn(all map[string]Assignment, nodes map[string]cluster.Node) map[string]bool {
	silent := m.silentNodes(nodes)
	if len(silent) == 0 {
		return nil
	}
	type workload struct{ box, name string }
	covered := map[workload]bool{}
	for _, a := range all {
		if a.Job == "" && !silent[a.Node] && instanceIP(a, nodes) != "" {
			covered[workload{a.Box, a.Workload}] = true
		}
	}
	out := map[string]bool{}
	for id, a := range all {
		if silent[a.Node] && covered[workload{a.Box, a.Workload}] {
			out[id] = true
		}
	}
	return out
}

// lost reports whether a is to be replaced because its node went silent. The
// node may still run it, so for a while there can be two; the node stops its
// own once it reports again. Instances with volumes are never lost in this
// sense: two writers would damage the data. Runs of a CronJob are not
// replaced either: the job's next run follows its schedule.
func lost(a Assignment, silent map[string]bool) bool {
	return silent[a.Node] && a.Job == "" && len(a.Volumes) == 0 && a.Spec.ReplaceLost()
}
