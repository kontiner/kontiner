package master

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/savana-id/kontiner/internal/instance"
	"github.com/savana-id/kontiner/internal/operation"
	"github.com/savana-id/kontiner/internal/scheduler"
	"github.com/savana-id/kontiner/internal/store"
)

// RepairBackoff caps the wait before a repair, and is the whole wait after an
// operation that did not succeed: its deployer or operator goes first.
//
// The first failure after a successful operation is repaired at once. Each
// further repair in a row waits twice as long, from RepairDelay up to
// RepairBackoff, so a Box whose replacements keep failing is not re-applied
// in a tight loop. RepairReset without a repair ends the row.
var (
	RepairDelay   = 10 * time.Second
	RepairBackoff = 2 * time.Minute
	RepairReset   = 10 * time.Minute
)

// RepairCaller is who the repair operations are recorded as.
const RepairCaller = "kontiner:controller/repair"

// repairBoxes re-applies a Box when an instance of its last successful
// revision failed outside any operation: typically its agent restarted (an
// upgrade, a reboot) and cleaned it up. Nothing else would place a
// replacement, so the Box would stay down until someone applied it again.
//
// It does the same for instances whose node stopped reporting (see lost), as
// soon as another node has room for at least one. If a repair could replace
// only some and the node then reports again, one more repair stops the surplus.
//
// The repair is an ordinary apply of the desired revision, which converges
// a proven revision by replacing its failed instances (see converge). A Box
// whose desired revision never succeeded is left to its deployer. Each set
// of failed instances is repaired at most once (the idempotency key names
// it), lost ones until they are replaced, and not before repairWait has passed since the Box's latest operation.
func (m *Master) repairBoxes(now time.Time) error {
	all, _, err := m.assignments()
	if err != nil {
		return err
	}
	nodes, _, err := m.nodeMap()
	if err != nil {
		return err
	}
	silent := m.silentNodes(nodes)
	failed, gone, boxSet := map[string][]Assignment{}, map[string][]Assignment{}, map[string]bool{}
	for _, a := range all {
		if a.retiring() || a.Job != "" {
			continue
		}
		if lost(a, silent) {
			gone[a.Box], boxSet[a.Box] = append(gone[a.Box], a), true
		} else if s := trusted(a, nodes); s != nil && s.Phase == instance.PhaseFailed || halted(a, nodes) {
			failed[a.Box], boxSet[a.Box] = append(failed[a.Box], a), true
		}
	}
	// Boxes whose lost instances are lost no more: replaced, or back.
	m.shortMu.Lock()
	back := map[string]bool{}
	for box := range m.short {
		if len(gone[box]) == 0 {
			back[box], boxSet[box] = true, true
		}
	}
	m.short = map[string]bool{}
	for box := range gone {
		m.short[box] = true
	}
	for box := range back {
		m.short[box] = true // until settled below
	}
	m.shortMu.Unlock()
	settled := func(box string) {
		m.shortMu.Lock()
		defer m.shortMu.Unlock()
		delete(m.short, box)
	}
	if len(boxSet) == 0 {
		return nil
	}
	ops, err := m.Operations.List()
	if err != nil {
		return err
	}
	history := map[string][]operation.Operation{}
	for _, op := range ops {
		history[op.Target] = append(history[op.Target], op)
	}
	boxes := make([]string, 0, len(boxSet))
	for b := range boxSet {
		boxes = append(boxes, b)
	}
	sort.Strings(boxes)
	var errs []error
	for _, box := range boxes {
		latest, surplus := "", false
		if h := history[boxTarget(box)]; len(h) > 0 {
			sort.Slice(h, func(i, j int) bool { return h[i].CreatedAt.After(h[j].CreatedAt) })
			if !h[0].Phase.Terminal() || now.Sub(h[0].UpdatedAt) < repairWait(h) {
				continue
			}
			latest, surplus = h[0].ID, back[box] && h[0].Caller == RepairCaller && h[0].Phase == operation.Failed
		}
		if back[box] {
			settled(box)
		}
		if err := m.repairBox(box, failed[box], gone[box], surplus, latest, all, now); err != nil {
			errs = append(errs, fmt.Errorf("repair box %s: %w", box, err))
		}
	}
	return errors.Join(errs...)
}

// repairWait is how long after the latest of a Box's operations (newest
// first, not empty) ended its next repair may start.
func repairWait(ops []operation.Operation) time.Duration {
	if ops[0].Phase != operation.Succeeded {
		return RepairBackoff
	}
	wait, next := time.Duration(0), time.Time{} // next: when the repair after op started
	for _, op := range ops {
		if op.Caller == AutoscalerCaller {
			continue // scaling says nothing about whether the repairs helped
		}
		if op.Caller != RepairCaller && op.Caller != GlobalCaller || !next.IsZero() && next.Sub(op.UpdatedAt) >= RepairReset {
			break
		}
		if wait = max(2*wait, RepairDelay); wait >= RepairBackoff {
			return RepairBackoff
		}
		next = op.CreatedAt
	}
	return wait
}

// repairBox re-applies box for its failed and gone (lost) instances, or for a
// surplus that a failed repair may have left. latest is its latest operation.
func (m *Master) repairBox(box string, failed, gone []Assignment, surplus bool, latest string, all map[string]Assignment, now time.Time) error {
	rec, err := m.GetBox(box)
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	st, err := m.BoxState(box)
	if err != nil {
		return err
	}
	if rec.Revision == 0 || st.LastSucceededRevision != rec.Revision {
		return nil
	}
	var ids []string
	for _, a := range failed {
		if rec.current(a) {
			ids = append(ids, a.InstanceID)
		}
	}
	replace, err := m.replaceable(rec, gone, all, now)
	if err != nil {
		return err
	}
	if replace || surplus {
		// Try again after an operation that did not help.
		ids = append(ids, "after "+latest)
	}
	if len(ids) == 0 {
		return nil // instances of an older revision: the next apply removes them
	}
	sort.Strings(ids)
	sum := sha256.Sum256([]byte(strings.Join(ids, ",")))
	key := fmt.Sprintf("repair/%s@%d/%s", box, rec.Revision, hex.EncodeToString(sum[:8]))
	b := rec.Bundle
	// keepScaled false: the stored bundle already holds the replica counts
	// in effect, so the repair records no new revision.
	_, err = m.applyBox(&b, key, RepairCaller, false, origin{action: ActionChange})
	if errors.Is(err, operation.ErrTargetBusy) {
		return nil // an operation started meanwhile; it converges the Box
	}
	return err
}

// replaceable reports whether a node has room for one of the lost instances.
// Without this, an operation would block the Box and achieve nothing.
func (m *Master) replaceable(rec BoxRecord, gone []Assignment, all map[string]Assignment, now time.Time) (bool, error) {
	if len(gone) == 0 {
		return false, nil
	}
	_, list, err := m.nodeMap()
	if err != nil {
		return false, err
	}
	fit := withAllocations(list, all)
	for _, w := range rec.Bundle.Workloads {
		for _, a := range gone {
			if !currentFor(a, w) {
				continue
			}
			req, err := request(w.Spec)
			if err != nil {
				return false, err
			}
			req.Now, req.HeartbeatGrace = now, HeartbeatGrace
			placeFor(&req, rec.Name, list)
			oneIngressPerNode(&req, rec.Name, w, all)
			if len(scheduler.Schedule(req, 1, fit).Placements) > 0 {
				return true, nil
			}
			break // the others of this workload need the same
		}
	}
	return false, nil
}
