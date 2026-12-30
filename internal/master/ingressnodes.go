package master

import (
	"errors"
	"fmt"
	"log"
	"slices"

	"github.com/savana-id/kontiner/internal/cluster"
	"github.com/savana-id/kontiner/internal/manifest"
	"github.com/savana-id/kontiner/internal/operation"
	"github.com/savana-id/kontiner/internal/scheduler"
	"github.com/savana-id/kontiner/internal/store"
)

// IngressCaller is who the operations are recorded as that adjust the number
// of ingress controllers to the nodes.
const IngressCaller = "kontiner:controller/ingress"

// ErrIngressNode refuses to keep the ingress controller off a node.
var ErrIngressNode = errors.New("the ingress controller always runs on " + cluster.SystemWorkerName)

// placement is which nodes are for a Box: system Boxes run on the dedicated
// worker, if there is one, and everything else elsewhere. The ingress
// controller runs on the dedicated worker and on the nodes marked for it.
func placement(box string, nodes []cluster.Node) scheduler.Request {
	req := scheduler.Request{SystemOnly: systemPlacement(box, nodes)}
	if box == IngressBox {
		req.IngressOnly = req.SystemOnly || slices.ContainsFunc(nodes, func(n cluster.Node) bool { return n.Ingress })
	}
	return req
}

// belongs reports whether n is a node for the Box of req.
func belongs(req scheduler.Request, n cluster.Node) bool {
	ok, _ := req.Eligible(n)
	return ok
}

// placeFor limits req to the nodes for the Box. all are the instances there
// are: two ingress controllers cannot share the host ports of a node.
func placeFor(req *scheduler.Request, box, workload string, nodes []cluster.Node, all map[string]Assignment) {
	p := placement(box, nodes)
	req.SystemOnly, req.IngressOnly = p.SystemOnly, p.IngressOnly
	if box != IngressBox || workload != IngressWorkload {
		return
	}
	req.OnePerNode, req.Taken = true, map[string]bool{}
	for _, a := range all {
		if a.Box == box && a.Workload == workload {
			req.Taken[a.Node] = true
		}
	}
}

// SetIngressNode records whether the ingress controller may run on a node, and
// starts or stops it there if it is installed.
func (m *Master) SetIngressNode(name string, on bool, caller string) (cluster.Node, error) {
	n, err := m.Nodes.Get(name)
	if err != nil {
		return n, err
	}
	if n.SystemWorker && !on {
		return n, ErrIngressNode
	}
	if n, err = m.changeNode(func() (cluster.Node, error) { return m.Nodes.SetIngress(name, on) }); err != nil {
		return n, err
	}
	if err := m.scaleIngress(caller, true); err != nil {
		return n, fmt.Errorf("node %s is recorded, but Traefik does not follow yet; try again: %w", name, err)
	}
	return n, nil
}

// tryScaleIngress adjusts only the number, for a change of a node that must
// not fail because of it, and from time to time. A Box that is busy is left
// for the next time.
func (m *Master) tryScaleIngress() {
	if err := m.scaleIngress(IngressCaller, false); err != nil && !errors.Is(err, operation.ErrTargetBusy) {
		log.Printf("ingress controller: adjusting it to the nodes: %v", err)
	}
}

// scaleIngress sets the number of ingress controllers to that of the nodes
// that can have one, at least 1. With move it also starts an operation if one is
// on another node.
func (m *Master) scaleIngress(caller string, move bool) error {
	rec, err := m.GetBox(IngressBox)
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	_, list, err := m.nodeMap()
	if err != nil {
		return err
	}
	all, _, err := m.assignments()
	if err != nil {
		return err
	}
	home, runs, moves := placement(IngressBox, list), map[string]bool{}, false
	for _, a := range all {
		if a.Box == IngressBox && a.Workload == IngressWorkload && !a.retiring() {
			runs[a.Node] = true
		}
	}
	want := 0
	for _, n := range list {
		switch {
		case !belongs(home, n):
			moves = moves || move && runs[n.Name]
		case home.IngressOnly && !evicting(n) && (n.Schedulable() || runs[n.Name]):
			want++
		}
	}
	want = max(want, 1)
	b := rec.Bundle
	b.Workloads = slices.Clone(b.Workloads)
	i := slices.IndexFunc(b.Workloads, func(w manifest.Named[manifest.WorkloadSpec]) bool { return w.Name == IngressWorkload })
	if i < 0 || b.Workloads[i].Spec.Replicas == want && !moves {
		return nil
	}
	b.Workloads[i].Spec.Replicas = want
	_, err = m.applyBox(&b, "", caller, false, origin{action: ActionChange})
	if errors.Is(err, operation.ErrTargetBusy) {
		return fmt.Errorf("the Box %s has an operation in progress: %w", IngressBox, err)
	}
	return err
}
