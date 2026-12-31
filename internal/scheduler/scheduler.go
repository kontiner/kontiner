// Package scheduler places workload replicas onto worker nodes. It considers
// resource requests, CPU architecture, labels, cordon/drain status, free disk,
// and named-volume locality, and spreads stateless replicas across nodes.
// Nodes that cannot take a replica are reported with a reason.
package scheduler

import (
	"fmt"
	"sort"
	"time"

	"github.com/savana-id/kontiner/internal/cluster"
)

// Request describes what a workload replica needs.
type Request struct {
	Resources       cluster.Resources
	SystemOnly      bool              // use only the dedicated system worker
	IngressOnly     bool              // use only it and the nodes marked for the ingress controller
	OnePerNode      bool              // never two of the replicas on one node
	Taken           map[string]bool   // with OnePerNode, nodes that have one already
	Arch            string            // required CPU arch; empty = any
	NodeSelector    map[string]string // required node labels
	NodePreference  map[string]string // node labels to look for first
	Running         map[string]int    // replicas that each node has already
	RequiredVolumes []string          // named volumes that pin placement
	// VolumeOwners names, for volumes that were ever moved, the node the
	// authoritative ownership record assigns them to: only that node may
	// take the replica, whatever copies other nodes still report.
	VolumeOwners map[string]string
	DiskBytes    int64 // scratch/disk headroom required
	// Now, when set, requires a node to have reported within
	// HeartbeatGrace (cluster.DefaultHeartbeatGrace when zero).
	Now            time.Time
	HeartbeatGrace time.Duration
}

// Eligible reports whether the node is one for the Box of req at all, whatever
// its state, and if not, why.
func (req Request) Eligible(n cluster.Node) (bool, string) {
	switch {
	case req.IngressOnly:
		if !n.SystemWorker && !n.Ingress {
			return false, "not marked for the ingress controller (kt node ingress)"
		}
	case req.SystemOnly && !n.SystemWorker:
		return false, "requires the dedicated system worker"
	case !req.SystemOnly && n.SystemWorker:
		return false, "reserved for system Boxes"
	}
	return true, ""
}

// Fit reports whether a node can take a replica of req, and if not, why.
func Fit(n cluster.Node, req Request) (bool, string) {
	if ok, why := req.Eligible(n); !ok {
		return false, why
	}
	if req.OnePerNode && req.Taken[n.Name] {
		return false, "has a replica already, and they use the same host ports"
	}
	if n.Fenced {
		return false, "node is fenced"
	}
	if !req.Now.IsZero() {
		grace := req.HeartbeatGrace
		if grace <= 0 {
			grace = cluster.DefaultHeartbeatGrace
		}
		if ok, why := n.Live(req.Now, grace); !ok {
			return false, why
		}
	}
	if n.Cordoned {
		return false, "node is cordoned"
	}
	if n.Draining {
		return false, "node is draining"
	}
	// A workload whose volumes are here can run nowhere else, and a new
	// instance of it takes little more space.
	if n.DiskPressure && !holdsAll(n, req.RequiredVolumes) {
		return false, "node is under disk pressure"
	}
	if req.Arch != "" && n.Arch != req.Arch {
		return false, fmt.Sprintf("arch mismatch: need %s, node is %s", req.Arch, n.Arch)
	}
	if ok, why := n.Matches(req.NodeSelector); !ok {
		return false, why
	}
	for _, vol := range req.RequiredVolumes {
		if owner, ok := req.VolumeOwners[vol]; ok && owner != n.Name {
			return false, fmt.Sprintf("volume %q is owned by %s", vol, owner)
		}
		if !n.HasVolume(vol) {
			return false, fmt.Sprintf("volume %q not present on node", vol)
		}
	}
	avail := n.Available()
	if avail.CPUMillis < req.Resources.CPUMillis {
		return false, fmt.Sprintf("insufficient cpu: need %dm, have %dm", req.Resources.CPUMillis, avail.CPUMillis)
	}
	if avail.MemBytes < req.Resources.MemBytes {
		return false, fmt.Sprintf("insufficient memory: need %d, have %d bytes", req.Resources.MemBytes, avail.MemBytes)
	}
	if n.FreeDiskBytes < req.DiskBytes {
		return false, fmt.Sprintf("insufficient disk: need %d, have %d bytes", req.DiskBytes, n.FreeDiskBytes)
	}
	return true, ""
}

func holdsAll(n cluster.Node, volumes []string) bool {
	for _, v := range volumes {
		if !n.HasVolume(v) {
			return false
		}
	}
	return len(volumes) > 0
}

// Unschedulable records a replica that could not be placed, with the reason
// each node rejected it.
type Unschedulable struct {
	Replica int
	Reasons map[string]string // node name -> reason
}

// Result is the outcome of scheduling.
type Result struct {
	Placements    []string // node name per placed replica, in order
	Unschedulable []Unschedulable
}

// Schedule places replicas of req across nodes. Of the nodes that fit it takes
// the one with the most labels of NodePreference, then with the fewest replicas
// of this workload (Running and those placed here), then with the most
// available CPU, then by name. Capacity is
// accounted as replicas are placed. Unplaceable replicas are reported with
// per-node reasons.
func Schedule(req Request, replicas int, nodes []cluster.Node) Result {
	// Work on copies so the caller's nodes are not mutated.
	work := make([]cluster.Node, len(nodes))
	copy(work, nodes)
	count, liked := make([]int, len(work)), make([]int, len(work))
	for i, n := range work {
		count[i] = req.Running[n.Name]
		for k, v := range req.NodePreference {
			if have, ok := n.Labels[k]; ok && have == v {
				liked[i]++
			}
		}
	}
	if req.OnePerNode {
		taken := map[string]bool{}
		for name := range req.Taken {
			taken[name] = true
		}
		req.Taken = taken
	}

	var res Result
	for r := 0; r < replicas; r++ {
		best := -1
		reasons := map[string]string{}
		for i := range work {
			if ok, why := Fit(work[i], req); !ok {
				reasons[work[i].Name] = why
				continue
			}
			if best == -1 || liked[i] > liked[best] || liked[i] == liked[best] && better(work[i], count[i], work[best], count[best]) {
				best = i
			}
		}
		if best == -1 {
			res.Unschedulable = append(res.Unschedulable, Unschedulable{Replica: r, Reasons: reasons})
			continue
		}
		res.Placements = append(res.Placements, work[best].Name)
		work[best].Allocated.CPUMillis += req.Resources.CPUMillis
		work[best].Allocated.MemBytes += req.Resources.MemBytes
		count[best]++
		if req.OnePerNode {
			req.Taken[work[best].Name] = true
		}
	}
	return res
}

// better reports whether candidate (a) is a better placement than the current
// best (b): fewer replicas, then more available CPU, then lower
// node name for determinism.
func better(a cluster.Node, aCount int, b cluster.Node, bCount int) bool {
	if aCount != bCount {
		return aCount < bCount
	}
	ac, bc := a.Available().CPUMillis, b.Available().CPUMillis
	if ac != bc {
		return ac > bc
	}
	return a.Name < b.Name
}

// NodeNames returns the sorted names of nodes (helper for callers/tests).
func NodeNames(nodes []cluster.Node) []string {
	names := make([]string, len(nodes))
	for i, n := range nodes {
		names[i] = n.Name
	}
	sort.Strings(names)
	return names
}
