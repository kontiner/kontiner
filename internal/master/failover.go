package master

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/savana-id/kontiner/internal/cluster"
	"github.com/savana-id/kontiner/internal/operation"
	"github.com/savana-id/kontiner/internal/store"
	"github.com/savana-id/kontiner/internal/volume"
)

// A failover gives the volumes of a lost node to their standby nodes. The
// operator says that the node writes no more; the master cannot know that.
//
//  1. The node is fenced: it stops everything once it is heard of again.
//  2. The ownership record names the standby node, at the next generation.
//  3. The standby node makes the volume from its newest copy (StandbyPromote).
//  4. Once it reports the volume, the Boxes that use it converge.
//
// When the old node is unfenced, it deletes its volume, as after any move
// (volume.Store.ReconcileMoves), and is the standby node from then on.

// ErrFailover means that a failover cannot be done.
var ErrFailover = errors.New("failover is not possible")

// failover is the last one of a volume.
type failover struct {
	From       string    `json:"from"`
	Epoch      uint64    `json:"epoch"`      // of the fence of From
	Generation uint64    `json:"generation"` // of the volume since
	At         time.Time `json:"at"`
	By         string    `json:"by,omitempty"`
	// Promoting is true until the new node reports the volume.
	Promoting bool   `json:"promoting,omitempty"`
	Error     string `json:"error,omitempty"` // of the last attempt
}

// FailoverVolume is what a failover does with a volume.
type FailoverVolume struct {
	Volume string `json:"volume"`
	To     string `json:"to,omitempty"`
	// CopiedAt is when the volume was as its copy is: later writes are lost.
	CopiedAt time.Time `json:"copiedAt,omitzero"`
	// Blocked says why the volume stays where it is.
	Blocked string `json:"blocked,omitempty"`
}

// FailoverPlan is what a failover of a node does.
type FailoverPlan struct {
	Node    string           `json:"node"`
	Volumes []FailoverVolume `json:"volumes"`
	// Blocked says why nothing can be done.
	Blocked string `json:"blocked,omitempty"`
}

func (p FailoverPlan) possible() bool {
	return p.Blocked == "" && slices.ContainsFunc(p.Volumes, func(v FailoverVolume) bool { return v.Blocked == "" })
}

// PlanFailover says what FailoverNode would do now.
func (m *Master) PlanFailover(name string, now time.Time) (FailoverPlan, error) {
	p := FailoverPlan{Node: name, Volumes: []FailoverVolume{}}
	n, err := m.Nodes.Get(name)
	if err != nil {
		return p, err
	}
	held, err := m.RestoreHoldActive()
	if err != nil {
		return p, err
	}
	if live, _ := n.Live(now, HeartbeatGrace); live && !n.Fenced {
		p.Blocked = name + " reports to the master: move its instances instead (POST /api/v1/instances/ID/migrate), or fence it first"
	} else if held {
		p.Blocked = "the control plane was restored, and not every worker has confirmed its volumes (kt restore status)"
	}
	nodes, _, err := m.nodeMap()
	if err != nil {
		return p, err
	}
	recs, err := m.standbys()
	if err != nil {
		return p, err
	}
	copies, err := listJSON[standbyCopy](m.KV, standbyCopyPrefix)
	if err != nil {
		return p, err
	}
	open, err := m.openMigrations()
	if err != nil {
		return p, err
	}
	moving := map[string]bool{}
	for _, mg := range open {
		for _, v := range mg.Volumes {
			moving[v.Name] = true
		}
	}
	at := map[string]int{} // in p.Volumes
	for _, v := range slices.Sorted(slices.Values(n.Volumes)) {
		active, err := m.activeNode(v, nodes)
		if err != nil {
			return p, err
		}
		if active != name {
			continue
		}
		fv := FailoverVolume{Volume: v, To: recs[v].target(active)}
		to, known := nodes[fv.To]
		live, why := to.Live(now, HeartbeatGrace)
		if c := copies[v]; c.Node == fv.To {
			fv.CopiedAt = c.Copy.TakenAt
		}
		switch {
		case fv.To == "":
			fv.Blocked = "it has no standby node"
		case moving[v]:
			fv.Blocked = "it is being moved"
		case !known:
			fv.Blocked = "there is no node " + fv.To
		case fv.CopiedAt.IsZero():
			fv.Blocked = "there is no copy on " + fv.To
		case !live:
			fv.Blocked = fv.To + ": " + why
		case !to.Schedulable():
			fv.Blocked = fv.To + " takes no new instances (cordoned, drained, or fenced)"
		case !to.HasFeature(cluster.FeatureStandbyFailover):
			fv.Blocked = "the agent on " + fv.To + " is too old"
		case to.HasVolume(v):
			fv.Blocked = fv.To + " still has an older copy of the volume itself"
		}
		at[v] = len(p.Volumes)
		p.Volumes = append(p.Volumes, fv)
	}

	// An instance needs all its volumes on one node.
	boxes, err := m.boxRecords()
	if err != nil {
		return p, err
	}
	for changed := true; changed; {
		changed = false
		for _, rec := range boxes {
			for _, w := range rec.Bundle.Workloads {
				why, to := "", ""
				var here []int
				for _, mount := range w.Spec.Volumes {
					i, ok := at[mount.Name]
					if !ok {
						continue
					}
					here = append(here, i)
					switch v := p.Volumes[i]; {
					case v.Blocked != "":
						why = fmt.Sprintf("workload %s/%s also needs volume %s, which cannot follow", rec.Name, w.Name, v.Volume)
					case to != "" && v.To != to:
						why = fmt.Sprintf("the volumes of workload %s/%s have different standby nodes", rec.Name, w.Name)
					default:
						to = v.To
					}
				}
				if why == "" {
					continue
				}
				for _, i := range here {
					if p.Volumes[i].Blocked == "" {
						p.Volumes[i].Blocked, changed = why, true
					}
				}
			}
		}
	}
	return p, nil
}

func (m *Master) boxRecords() ([]BoxRecord, error) {
	s, err := m.snapshot()
	if err != nil {
		return nil, err
	}
	return s.boxes, nil
}

// FailoverNode fences a lost node and gives the volumes that can follow to
// their standby nodes. method is how the caller made sure that the node writes
// no more, as for an unfence. Doing it again goes on with what is left.
func (m *Master) FailoverNode(name, method, caller string, now time.Time) (FailoverPlan, error) {
	if !cluster.ValidStopMethod(method) {
		return FailoverPlan{}, fmt.Errorf("%w: the method must be stop, power, or storage", ErrFailover)
	}
	p, err := m.PlanFailover(name, now)
	if err != nil {
		return p, err
	}
	if !p.possible() {
		why := p.Blocked
		if why == "" {
			why = "no volume on " + name + " can follow"
			for _, v := range p.Volumes {
				why += fmt.Sprintf("; %s: %s", v.Volume, v.Blocked)
			}
		}
		return p, fmt.Errorf("%w: %s", ErrFailover, why)
	}
	n, err := m.FenceNode(name, now, caller)
	if err != nil {
		return p, err
	}
	copies, err := listJSON[standbyCopy](m.KV, standbyCopyPrefix)
	if err != nil {
		return p, err
	}
	for _, v := range p.Volumes {
		if v.Blocked != "" {
			continue
		}
		from, moved, err := volume.LoadOwnership(m.KV, v.Volume)
		if err != nil {
			return p, err
		}
		if !moved {
			from = volume.Ownership{Owner: name, Generation: max(copies[v.Volume].Copy.Generation, 1)}
		}
		to := volume.Ownership{Owner: v.To, Generation: from.Generation + 1}
		// First, so that the node does not create the volume empty.
		err = m.updateStandby(v.Volume, func(s *standby) bool {
			s.Failover = &failover{From: name, Epoch: n.FenceEpoch, Generation: to.Generation, At: now.UTC(), By: caller, Promoting: true}
			return true
		})
		if err != nil {
			return p, err
		}
		if err := volume.EnsureOwnership(m.KV, v.Volume, from); err != nil {
			return p, fmt.Errorf("volume %s: %w", v.Volume, err)
		}
		if err := volume.SwitchOwnership(m.KV, v.Volume, from, to); err != nil {
			return p, fmt.Errorf("volume %s: %w", v.Volume, err)
		}
		if err := m.moveVolumeRequest(v.Volume, v.To); err != nil {
			return p, fmt.Errorf("volume %s: %w", v.Volume, err)
		}
	}
	m.notifyAll()
	return p, nil
}

// updateStandby changes the record of a volume; change returns false to leave
// it as it is.
func (m *Master) updateStandby(name string, change func(*standby) bool) error {
	return updateJSON(m.KV, standbyPrefix+name, change)
}

// promoting reports whether the failover is waiting for the volume, which the
// ownership record already gives to node.
func (s standby) promoting(o volume.Ownership) bool {
	return s.Failover != nil && s.Failover.Promoting && o.Generation == s.Failover.Generation && o.Owner != s.Failover.From
}

// finishFailovers has the Boxes converge once their volumes are there.
func (m *Master) finishFailovers(now time.Time) error {
	recs, err := m.standbys()
	if err != nil {
		return err
	}
	var errs []error
	for _, v := range slices.Sorted(maps.Keys(recs)) {
		f := recs[v].Failover
		if f == nil || !f.Promoting {
			continue
		}
		o, _, err := volume.LoadOwnership(m.KV, v)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		done := false
		if recs[v].promoting(o) {
			// In case the master stopped before it did this.
			if err := m.moveVolumeRequest(v, o.Owner); err != nil {
				errs = append(errs, err)
				continue
			}
			n, err := m.Nodes.Get(o.Owner)
			if err != nil {
				errs = append(errs, err)
				continue
			}
			done = n.HasVolume(v)
		} else if now.Sub(f.At) < time.Minute {
			continue // FailoverNode is at it
		}
		if !done && recs[v].promoting(o) {
			continue
		}
		at := f.At
		if err := m.updateStandby(v, func(s *standby) bool {
			if s.Failover == nil || !s.Failover.At.Equal(at) {
				return false
			}
			s.Failover.Promoting, s.Failover.Error = false, ""
			if !done { // it stopped before the switch: there was no failover
				s.Failover = nil
			}
			return true
		}); err != nil {
			errs = append(errs, err)
			continue
		}
		if done {
			errs = append(errs, m.convergeUsers(v, f.By))
		}
	}
	return errors.Join(errs...)
}

// convergeUsers applies the Boxes again whose workloads mount the volume.
func (m *Master) convergeUsers(name, caller string) error {
	boxes, err := m.boxRecords()
	if err != nil {
		return err
	}
	var errs []error
	for _, rec := range boxes {
		uses := false
		for _, w := range rec.Bundle.Workloads {
			for _, mount := range w.Spec.Volumes {
				uses = uses || mount.Name == name
			}
		}
		if !uses {
			continue
		}
		b := rec.Bundle
		if _, err := m.ApplyBox(&b, "", caller); errors.Is(err, operation.ErrTargetBusy) {
			m.notify(rec.Name)
		} else if err != nil {
			errs = append(errs, fmt.Errorf("box %s: %w", rec.Name, err))
		}
	}
	return errors.Join(errs...)
}

// failedOver reports whether all volumes of an instance were given to another
// node after it was placed, on the word of an operator that it runs no more.
func (m *Master) failedOver(a Assignment, recs map[string]standby) (bool, error) {
	for _, v := range a.Volumes {
		f := recs[v].Failover
		if f == nil || f.From != a.Node || a.PlacedEpoch >= f.Epoch {
			return false, nil
		}
		o, _, err := volume.LoadOwnership(m.KV, v)
		if err != nil || o.Generation < f.Generation {
			return false, err
		}
	}
	return len(a.Volumes) > 0, nil
}

// RecordPromotion records why node could not make a volume from its copy.
func (m *Master) RecordPromotion(name, node, failed string) error {
	o, _, err := volume.LoadOwnership(m.KV, name)
	if err != nil {
		return err
	}
	if _, err := m.KV.Get(standbyPrefix + name); errors.Is(err, store.ErrNotFound) {
		return nil
	}
	failed = oneLine(failed)
	return m.updateStandby(name, func(s *standby) bool {
		if o.Owner != node || !s.promoting(o) || s.Failover.Error == failed {
			return false
		}
		s.Failover.Error = failed
		return true
	})
}

// oneLine makes an error of a worker short enough to show.
func oneLine(s string) string {
	s = strings.Join(strings.Fields(s), " ")
	if len(s) > 300 {
		s = strings.ToValidUTF8(s[:300], "") + "..."
	}
	return s
}
