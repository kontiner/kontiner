package master

import (
	"errors"
	"fmt"
	"log"
	"maps"
	"net/netip"
	"slices"
	"time"

	"github.com/savana-id/kontiner/internal/cluster"
	"github.com/savana-id/kontiner/internal/podnet"
	"github.com/savana-id/kontiner/internal/volume"
)

// A volume with "failover: automatic" goes on from its standby copy without an
// operator. The master cannot tell a lost node from one that is cut off, so the
// node has to stop by itself, and the master waits until it must have:
//
//   - The active node runs the volume's instance only while the master or the
//     standby node answered it within LeaseTime. If neither did, it stops the
//     instance, in the instance's stop time and KillMargin. If it cannot, or if
//     its agent hangs, a watchdog restarts the host within WatchdogTime.
//   - Once the active node is silent, the master asks the standby node to
//     refuse such answers. It does if it had no contact for LeaseTime either.
//     From then on nothing makes the active node go on.
//   - After failoverWait more, in which neither the active node was heard of
//     nor the standby node stopped refusing, the volume fails over.
//
// The active node says which volumes it guards like this (Node.Guarded), and
// only those fail over. The master takes a volume from that list before it
// tells the node to guard it no more.
//
// The wait is kept in memory: a master that starts anew waits anew.

const (
	// LeaseTime is how long an instance may run after the last answer.
	LeaseTime = 20 * time.Second
	// KillMargin is how much longer than its stop time an instance may take.
	KillMargin = 5 * time.Second
	// WatchdogTime is how soon the host restarts once the agent hangs.
	WatchdogTime = 15 * time.Second
	// waitMargin is for the rest: clocks that differ, slow timers.
	waitMargin = 5 * time.Second

	// FailoverCaller is who automatic failovers are recorded as.
	FailoverCaller = "kontiner:controller/failover"
)

// GuardPort is where the standby node answers, on the first address of its
// instance network, which only other workers reach.
const GuardPort = 9435

// failoverWait is from the refusal of the standby node to the failover.
func failoverWait(stop time.Duration) time.Duration {
	return LeaseTime + stop + KillMargin + WatchdogTime + waitMargin
}

// GuardTask is a volume whose instance the worker stops when neither the master
// nor the standby node answers.
type GuardTask struct {
	Volume string `json:"volume"`
	Peer   string `json:"peer"`    // the standby node
	Addr   string `json:"address"` // where it answers
}

// suspicion is that a volume's node is lost.
type suspicion struct {
	from, to  string
	heartbeat time.Time // the last one of from
	refused   time.Time // since when to refuses; zero: not yet
}

// guardable returns, for the volumes on node that can fail over by themselves,
// the standby node; and for the others that are to, why not.
func (m *Master) guardable(node string, recs map[string]standby, nodes map[string]cluster.Node, now time.Time) (map[string]string, map[string]string, error) {
	to, why := map[string]string{}, map[string]string{}
	copies, err := listJSON[standbyCopy](m.KV, standbyCopyPrefix)
	if err != nil {
		return nil, nil, err
	}
	for v, rec := range recs {
		if !rec.Automatic || rec.Failover != nil && rec.Failover.Promoting {
			continue
		}
		active, err := m.activeNode(v, nodes)
		if err != nil {
			return nil, nil, err
		}
		if active != node {
			continue
		}
		target := rec.target(active)
		c := copies[v]
		switch blocked := standbyBlocked(active, target, nodes, now); {
		case blocked != "":
			why[v] = blocked
		case c.Node != target || c.Copy.Name == "":
			why[v] = "there is no copy on " + target + " yet"
		case !nodes[target].Schedulable():
			why[v] = target + " takes no new instances (cordoned, drained, or fenced)"
		case !nodes[active].HasFeature(cluster.FeatureSelfStop):
			why[v] = "the agent on " + active + " is too old, or runs without an instance network"
		case !nodes[target].HasFeature(cluster.FeatureSelfStop):
			why[v] = "the agent on " + target + " is too old, or runs without an instance network"
		default:
			to[v] = target
		}
	}
	boxes, err := m.boxRecords()
	if err != nil {
		return nil, nil, err
	}
	maps.Copy(why, together(to, boxes))
	return to, why, nil
}

// together removes from set (volume -> node) those whose workload also needs a
// volume that is not in it, or that goes to another node, and says why.
func together(set map[string]string, boxes []BoxRecord) map[string]string {
	why := map[string]string{}
	for changed := true; changed; {
		changed = false
		for _, rec := range boxes {
			for _, w := range rec.Bundle.Workloads {
				alone, other := "", ""
				for _, a := range w.Spec.Volumes {
					for _, b := range w.Spec.Volumes {
						if to, ok := set[a.Name]; ok && set[b.Name] != to {
							alone, other = a.Name, b.Name
						}
					}
				}
				if alone != "" {
					delete(set, alone)
					why[alone] = fmt.Sprintf("workload %s/%s also needs volume %s, which cannot go to the same node by itself", rec.Name, w.Name, other)
					changed = true
				}
			}
		}
	}
	return why
}

// GuardTasks are the volumes whose instances node must stop by itself. What it
// guards and need not any more is taken from the record first.
func (m *Master) GuardTasks(node string, now time.Time) ([]GuardTask, error) {
	out := []GuardTask{}
	recs, err := m.standbys()
	if err != nil {
		return nil, err
	}
	nodes, _, err := m.nodeMap()
	if err != nil {
		return nil, err
	}
	to, _, err := m.guardable(node, recs, nodes, now)
	if err != nil {
		return nil, err
	}
	for _, v := range slices.Sorted(maps.Keys(to)) {
		subnet, err := m.NodeSubnet(to[v])
		if err != nil {
			return nil, err
		}
		p, err := netip.ParsePrefix(subnet)
		if err != nil {
			return nil, err
		}
		out = append(out, GuardTask{Volume: v, Peer: to[v], Addr: netip.AddrPortFrom(podnet.Gateway(p), GuardPort).String()})
	}
	was := nodes[node].Guarded
	still := slices.DeleteFunc(slices.Clone(was), func(v string) bool { _, ok := to[v]; return !ok })
	if len(still) != len(was) {
		if _, err := m.Nodes.SetGuarded(node, still); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// StandbyWatch are the volumes for which node must refuse to answer their
// active node, unless that one was in contact with it.
func (m *Master) StandbyWatch(node string) []string {
	m.suspectMu.Lock()
	defer m.suspectMu.Unlock()
	var out []string
	for v, s := range m.suspects {
		if s.to == node {
			out = append(out, v)
		}
	}
	slices.Sort(out)
	return out
}

// NoteContact is called before a request of node is worked on: its volumes stay
// where they are. If they are switched already, the answer says so.
func (m *Master) NoteContact(node string) {
	m.suspectMu.Lock()
	defer m.suspectMu.Unlock()
	for v, s := range m.suspects {
		if s.from == node {
			log.Printf("failover: volume %s: %s is back", v, node)
			delete(m.suspects, v)
		}
	}
}

// NoteRefusing records for which volumes node refuses to answer now.
func (m *Master) NoteRefusing(node string, volumes []string, now time.Time) {
	m.suspectMu.Lock()
	defer m.suspectMu.Unlock()
	for v, s := range m.suspects {
		switch {
		case s.to != node:
		case !slices.Contains(volumes, v):
			s.refused = time.Time{}
		case s.refused.IsZero():
			s.refused = now
		}
	}
}

// autoFailover suspects silent nodes, and fails their volumes over once they
// must have stopped.
func (m *Master) autoFailover(now time.Time) error {
	if m.simulated {
		return nil
	}
	recs, err := m.standbys()
	if err != nil {
		return err
	}
	nodes, _, err := m.nodeMap()
	if err != nil {
		return err
	}
	silent := m.silentNodes(nodes)
	want := map[string]*suspicion{}
	plans := map[string]FailoverPlan{}
	for v, rec := range recs {
		if !rec.Automatic || rec.Failover != nil && rec.Failover.Promoting {
			continue
		}
		active, err := m.activeNode(v, nodes)
		if err != nil {
			return err
		}
		n := nodes[active]
		// A fenced node is in the hands of an operator.
		if active == "" || !silent[active] || n.Fenced || !slices.Contains(n.Guarded, v) {
			continue
		}
		p, ok := plans[active]
		if !ok {
			if p, err = m.PlanFailover(active, now); err != nil {
				return err
			}
			plans[active] = p
		}
		for _, fv := range p.Volumes {
			if fv.Volume == v && fv.Blocked == "" && p.Blocked == "" {
				want[v] = &suspicion{from: active, to: fv.To, heartbeat: n.LastHeartbeat}
			}
		}
	}
	// Held until the volumes are switched: see NoteContact.
	m.suspectMu.Lock()
	defer m.suspectMu.Unlock()
	for v, s := range want {
		if old := m.suspects[v]; old != nil && old.from == s.from && old.to == s.to && old.heartbeat.Equal(s.heartbeat) {
			s.refused = old.refused
		} else {
			log.Printf("failover: volume %s: %s is silent; asking %s to refuse it", v, s.from, s.to)
		}
	}
	for v, old := range m.suspects {
		if want[v] == nil {
			log.Printf("failover: volume %s: given up, %s is not lost, or its volume cannot follow", v, old.from)
		}
	}
	m.suspects = want
	ready := map[string]map[string]string{} // by lost node
	all, _, err := m.assignments()
	if err != nil {
		return err
	}
	left := map[string][]string{} // the instances of each volume
	for v, s := range want {
		stop := time.Duration(0)
		for _, a := range all {
			if a.Node == s.from && slices.Contains(a.Volumes, v) {
				stop = max(stop, a.Spec.StopTime())
				left[v] = append(left[v], a.InstanceID)
			}
		}
		if !s.refused.IsZero() && now.Sub(s.refused) >= failoverWait(stop) {
			if ready[s.from] == nil {
				ready[s.from] = map[string]string{}
			}
			ready[s.from][v] = s.to
		}
	}
	if len(ready) == 0 {
		return nil
	}
	boxes, err := m.boxRecords()
	if err != nil {
		return err
	}
	var errs []error
	for from, set := range ready {
		together(set, boxes)
		// A report in between means that it is back.
		n, err := m.Nodes.Get(from)
		if err != nil || !n.LastHeartbeat.Equal(nodes[from].LastHeartbeat) || n.Fenced {
			errs = append(errs, err)
			continue
		}
		for _, v := range slices.Sorted(maps.Keys(set)) {
			log.Printf("failover: volume %s goes from %s, which is lost, to %s", v, from, set[v])
			if err := m.switchVolume(v, set[v], failover{From: from, Instances: left[v], By: FailoverCaller}, now); err != nil {
				errs = append(errs, err)
				continue // tried again
			}
			delete(m.suspects, v)
		}
	}
	m.notifyAll()
	return errors.Join(errs...)
}

// automaticText is whether a volume can fail over by itself.
func (m *Master) automaticText(v, active string, nodes map[string]cluster.Node, why map[string]string) (ready bool, reason string) {
	n := nodes[active]
	m.suspectMu.Lock()
	s := m.suspects[v]
	m.suspectMu.Unlock()
	switch {
	case s != nil:
		return true, s.from + " is lost: waiting until it must have stopped"
	case active == "":
		return false, "the volume is on no node yet"
	case why[v] != "":
		return false, why[v]
	case slices.Contains(n.Guarded, v):
		return true, ""
	case n.GuardError != "":
		return false, active + ": " + n.GuardError
	}
	return false, active + " does not watch itself yet"
}

// switchVolume gives a volume of a lost node to its standby node, which makes
// it from its copy. f says from where, by whom, and what is left there.
func (m *Master) switchVolume(name, target string, f failover, now time.Time) error {
	from, moved, err := volume.LoadOwnership(m.KV, name)
	if err != nil {
		return err
	}
	if !moved {
		copies, err := listJSON[standbyCopy](m.KV, standbyCopyPrefix)
		if err != nil {
			return err
		}
		from = volume.Ownership{Owner: f.From, Generation: max(copies[name].Copy.Generation, 1)}
	}
	to := volume.Ownership{Owner: target, Generation: from.Generation + 1}
	f.Generation, f.At, f.Promoting = to.Generation, now.UTC(), true
	// First, so that the node does not create the volume empty.
	err = m.updateStandby(name, func(s *standby) bool {
		s.Failover = &f
		return true
	})
	if err != nil {
		return err
	}
	if err := volume.EnsureOwnership(m.KV, name, from); err != nil {
		return fmt.Errorf("volume %s: %w", name, err)
	}
	if err := volume.SwitchOwnership(m.KV, name, from, to); err != nil {
		return fmt.Errorf("volume %s: %w", name, err)
	}
	if err := m.moveVolumeRequest(name, target); err != nil {
		return fmt.Errorf("volume %s: %w", name, err)
	}
	return nil
}
