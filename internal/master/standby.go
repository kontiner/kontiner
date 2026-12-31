package master

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/savana-id/kontiner/internal/cluster"
	"github.com/savana-id/kontiner/internal/manifest"
	"github.com/savana-id/kontiner/internal/store"
	"github.com/savana-id/kontiner/internal/volume"
)

// A volume can name a standby node, which is sent what changed in it every
// StandbyEvery (volume.Store.SendStandby). The workers do that by themselves;
// the master says who sends and who receives, passes the data on, and records
// the copy that the standby node confirmed.

const (
	// StandbyEvery is the time between the starts of two copies.
	StandbyEvery = 30 * time.Second
	// StandbyLate is the age from which an operator is warned about a copy.
	StandbyLate = 5 * time.Minute
)

// Roles of a node in the copying of a volume.
const (
	StandbySend    = "send"
	StandbyReceive = "receive"
	StandbyPromote = "promote" // the volume was failed over to it: see failover.go
)

// StandbyTask is a volume that a worker sends or receives until it is no
// longer listed.
type StandbyTask struct {
	Volume string `json:"volume"`
	Role   string `json:"role"`
	// EverySeconds is the time between the starts of two copies.
	EverySeconds int `json:"everySeconds"`
	// Generation is that of the volume to make (StandbyPromote).
	Generation uint64 `json:"generation,omitempty"`
}

// standby is the node that a volume names, as the last apply said.
type standby struct {
	Node      string    `json:"node,omitempty"`      // empty: none any more
	Automatic bool      `json:"automatic,omitempty"` // failover: see autofailover.go
	UpdatedBy string    `json:"updatedBy,omitempty"`
	UpdatedAt time.Time `json:"updatedAt"`
	Failover  *failover `json:"failover,omitempty"`
}

// target is the node that holds the copy of a volume on active. After a
// failover to the node that the manifest names, that is the one it came from.
func (s standby) target(active string) string {
	if active != "" && active == s.Node && s.Failover != nil && s.Failover.From != active {
		return s.Failover.From
	}
	return s.Node
}

// standbyCopy is the last copy that a standby node confirmed, and the error of
// every attempt since.
type standbyCopy struct {
	Node  string             `json:"node"`
	Copy  volume.StandbyCopy `json:"copy"`            // without a name when there is none yet
	Bytes int64              `json:"bytes,omitempty"` // that were sent for it
	// UsedBytes is what the volume used then, if that was known.
	UsedBytes *uint64   `json:"usedBytes,omitempty"`
	Error     string    `json:"error,omitempty"`
	ErrorAt   time.Time `json:"errorAt,omitzero"`
}

const (
	standbyPrefix     = "standby/"
	standbyCopyPrefix = "standbycopy/"
)

func listJSON[T any](kv store.KV, prefix string) (map[string]T, error) {
	items, err := kv.List(prefix)
	if err != nil {
		return nil, err
	}
	out := map[string]T{}
	for k, it := range items {
		var v T
		if err := json.Unmarshal(it.Value, &v); err != nil {
			return nil, fmt.Errorf("%s: %w", k, err)
		}
		out[strings.TrimPrefix(k, prefix)] = v
	}
	return out, nil
}

// updateJSON changes the record at key, which is new if there is none, with a
// compare-and-swap; change returns false to leave it as it is.
func updateJSON[T any](kv store.KV, key string, change func(*T) bool) error {
	for {
		var v T
		rev := int64(0)
		it, err := kv.Get(key)
		switch {
		case err == nil:
			if err := json.Unmarshal(it.Value, &v); err != nil {
				return fmt.Errorf("%s: %w", key, err)
			}
			rev = it.Revision
		case !errors.Is(err, store.ErrNotFound):
			return err
		}
		if !change(&v) {
			return nil
		}
		raw, err := json.Marshal(v)
		if err != nil {
			return err
		}
		if _, err := kv.Put(key, raw, rev); !errors.Is(err, store.ErrConflict) {
			return err
		}
	}
}

func (m *Master) standbys() (map[string]standby, error) {
	return listJSON[standby](m.KV, standbyPrefix)
}

// standbyChoice is what a manifest says of a volume; without a node, that it
// has no standby.
type standbyChoice struct {
	node      string
	automatic bool
}

// checkStandbys returns what recording b changes, without a node for a volume that has none any more. It refuses, as an invalid manifest, a node
// that cannot be one (strict).
func (m *Master) checkStandbys(b *manifest.Bundle, strict bool) (map[string]standbyChoice, error) {
	cur, err := m.standbys()
	if err != nil {
		return nil, err
	}
	nodes, _, err := m.nodeMap()
	if err != nil {
		return nil, err
	}
	set := map[string]standbyChoice{}
	var problems []string
	for _, mb := range b.Members {
		want, is := standbyChoice{mb.Standby, mb.Failover == manifest.FailoverAutomatic}, cur[mb.Name]
		if mb.Kind != "Volume" || want == (standbyChoice{is.Node, is.Automatic}) {
			continue
		}
		set[mb.Name] = want
		if mb.Standby == "" || mb.Standby == is.Node {
			continue
		}
		if n, ok := nodes[mb.Standby]; !ok {
			problems = append(problems, fmt.Sprintf("volume %q: there is no node %q to be its standby", mb.Name, mb.Standby))
		} else if active, err := m.activeNode(mb.Name, nodes); err != nil {
			return nil, err
		} else if active == n.Name {
			problems = append(problems, fmt.Sprintf("volume %q is on %s itself: its standby must be another node", mb.Name, mb.Standby))
		}
	}
	if strict && len(problems) > 0 {
		return nil, &manifest.Error{Problems: problems}
	}
	return set, nil
}

func (m *Master) setStandbys(set map[string]standbyChoice, caller string, now time.Time) error {
	for _, name := range slices.Sorted(maps.Keys(set)) {
		// What a failover left stays: the old instance is let go by it.
		if err := m.updateStandby(name, func(s *standby) bool {
			s.Node, s.Automatic, s.UpdatedBy, s.UpdatedAt = set[name].node, set[name].automatic, caller, now.UTC()
			return true
		}); err != nil {
			return err
		}
	}
	if len(set) > 0 {
		m.notifyAll()
	}
	return nil
}

// activeNode is the node whose copy is the volume, or "".
func (m *Master) activeNode(name string, nodes map[string]cluster.Node) (string, error) {
	o, moved, err := volume.LoadOwnership(m.KV, name)
	if err != nil {
		return "", err
	}
	if moved {
		if n, ok := nodes[o.Owner]; ok && n.HasVolume(name) {
			return o.Owner, nil
		}
		return "", nil
	}
	on := ""
	for _, n := range nodes {
		if n.HasVolume(name) {
			if on != "" {
				return "", nil // two copies and no record: not for us to say
			}
			on = n.Name
		}
	}
	return on, nil
}

// standbyBlocked says why a volume on active cannot be copied to its standby
// node now, or "".
func standbyBlocked(active, to string, nodes map[string]cluster.Node, now time.Time) string {
	if active == "" {
		return "the volume is on no node yet"
	}
	if active == to {
		return "the volume is on its standby node itself: name another node"
	}
	for _, name := range []string{active, to} {
		n, ok := nodes[name]
		switch live, why := n.Live(now, HeartbeatGrace); {
		case !ok:
			return "there is no node " + name
		case n.Fenced:
			return name + " is fenced"
		case !live:
			return name + ": " + why
		case !n.HasFeature(cluster.FeatureStandby):
			return "the agent on " + name + " is too old, or its volumes are not on Btrfs"
		}
	}
	if nodes[to].DiskPressure {
		return to + " is low on disk space"
	}
	return ""
}

// StandbyTasks are the volumes that node sends or receives now.
func (m *Master) StandbyTasks(node string, now time.Time) ([]StandbyTask, error) {
	recs, err := m.standbys()
	if err != nil || len(recs) == 0 {
		return nil, err
	}
	// Until the workers have confirmed what they hold, the records can be
	// older than the volumes.
	if held, err := m.RestoreHoldActive(); err != nil || held {
		return nil, err
	}
	nodes, _, err := m.nodeMap()
	if err != nil {
		return nil, err
	}
	var out []StandbyTask
	for _, v := range slices.Sorted(maps.Keys(recs)) {
		active, err := m.activeNode(v, nodes)
		if err != nil {
			return nil, err
		}
		o, _, err := volume.LoadOwnership(m.KV, v)
		if err != nil {
			return nil, err
		}
		if recs[v].promoting(o) {
			if o.Owner == node {
				out = append(out, StandbyTask{Volume: v, Role: StandbyPromote, Generation: o.Generation})
			}
			continue
		}
		to := recs[v].target(active)
		if to == "" {
			continue
		}
		if node != active && node != to || standbyBlocked(active, to, nodes, now) != "" {
			continue
		}
		t := StandbyTask{Volume: v, Role: StandbySend, EverySeconds: int(StandbyEvery / time.Second)}
		if node == to {
			t.Role = StandbyReceive
		}
		out = append(out, t)
	}
	return out, nil
}

// StandbyDrop picks from volumes, which node has copies of without a task, the
// ones that it may delete them of. A copy is needed when the volume is lost,
// so it goes only while the volume is seen on a live node, and, when another
// node was named, once that one has a copy. The record of such a copy goes here.
func (m *Master) StandbyDrop(node string, volumes []string, now time.Time) ([]string, error) {
	out := []string{}
	if held, err := m.RestoreHoldActive(); err != nil || held {
		return out, err
	}
	recs, err := m.standbys()
	if err != nil {
		return nil, err
	}
	copies, err := listJSON[standbyCopy](m.KV, standbyCopyPrefix)
	if err != nil {
		return nil, err
	}
	nodes, _, err := m.nodeMap()
	if err != nil {
		return nil, err
	}
	for _, v := range volumes {
		active, err := m.activeNode(v, nodes)
		if err != nil {
			return nil, err
		}
		if active == "" || nodes[active].Fenced {
			continue
		}
		if live, _ := nodes[active].Live(now, HeartbeatGrace); !live {
			continue
		}
		to := recs[v].target(active)
		switch {
		case to == "" || to == active:
			// There is no standby, or the volume itself was moved to it, and
			// then every copy is older than the volume.
		case active == node, to == node:
			continue
		case copies[v].Node != to || copies[v].Copy.Name == "":
			continue
		}
		if copies[v].Node == node { // before it goes, so that nothing counts on it
			if err := m.KV.Delete(standbyCopyPrefix+v, -1); err != nil && !errors.Is(err, store.ErrNotFound) {
				return nil, err
			}
		}
		out = append(out, v)
	}
	return out, nil
}

// RecordStandby records how a copy of a volume to node ended.
func (m *Master) RecordStandby(name, node string, c volume.StandbyCopy, bytes int64, failed error, now time.Time) error {
	var used *uint64
	if failed == nil {
		nodes, _, err := m.nodeMap()
		if err != nil {
			return err
		}
		active, err := m.activeNode(name, nodes)
		if err != nil {
			return err
		}
		used = nodes[active].VolumeUsage[name].UsedBytes
	}
	return updateJSON(m.KV, standbyCopyPrefix+name, func(rec *standbyCopy) bool {
		if rec.Node != node {
			*rec = standbyCopy{Node: node}
		}
		if failed == nil {
			rec.Copy, rec.Bytes, rec.UsedBytes, rec.Error, rec.ErrorAt = c, bytes, used, "", time.Time{}
		} else {
			rec.Error, rec.ErrorAt = oneLine(failed.Error()), now.UTC()
		}
		return true
	})
}

// StandbyStatus is how the copy of a volume on its standby node is.
type StandbyStatus struct {
	Node string `json:"node"`
	// CopiedAt is when the volume was as the copy is; absent without a copy.
	CopiedAt time.Time `json:"copiedAt,omitzero"`
	// UsedBytes is what the copy takes on the standby node, which the storage
	// limit of a Box does not count. Absent when it is not known.
	UsedBytes *uint64 `json:"usedBytes,omitempty"`
	// Late means that there is no copy, or none of the last StandbyLate.
	Late bool `json:"late,omitempty"`
	// Reason says why the last attempt failed, or none is made.
	Reason string `json:"reason,omitempty"`
	// Failover is "automatic" for a volume that fails over by itself, or
	// "blocked" for one that is to, but cannot now for FailoverReason.
	Failover       string `json:"failover,omitempty"`
	FailoverReason string `json:"failoverReason,omitempty"`
}

// standbyStatus is by volume, for those that name a standby node.
func (m *Master) standbyStatus(nodes map[string]cluster.Node, now time.Time) (map[string]StandbyStatus, error) {
	recs, err := m.standbys()
	if err != nil || len(recs) == 0 {
		return nil, err
	}
	copies, err := listJSON[standbyCopy](m.KV, standbyCopyPrefix)
	if err != nil {
		return nil, err
	}
	out := map[string]StandbyStatus{}
	why := map[string]map[string]string{} // by active node
	for v, rec := range recs {
		active, err := m.activeNode(v, nodes)
		if err != nil {
			return nil, err
		}
		st := StandbyStatus{Node: rec.target(active)}
		if st.Node == "" {
			continue
		}
		if c := copies[v]; c.Node == st.Node {
			st.CopiedAt, st.UsedBytes, st.Reason = c.Copy.TakenAt, c.UsedBytes, c.Error
		}
		if active == st.Node { // what it has is older than the volume
			st.CopiedAt, st.UsedBytes = time.Time{}, nil
		}
		if why := standbyBlocked(active, st.Node, nodes, now); why != "" {
			st.Reason = why
		}
		if f := rec.Failover; f != nil && f.Promoting {
			st.Reason = "the volume is being made from the copy"
			if f.Error != "" {
				st.Reason += ", which failed: " + f.Error
			}
		}
		st.Late = st.CopiedAt.IsZero() || now.Sub(st.CopiedAt) > StandbyLate
		if rec.Automatic {
			if why[active] == nil && active != "" {
				if _, why[active], err = m.guardable(active, recs, nodes, now); err != nil {
					return nil, err
				}
			}
			ready := false
			st.Failover = "automatic"
			if ready, st.FailoverReason = m.automaticText(v, active, nodes, why[active]); !ready {
				st.Failover = "blocked"
			}
		}
		out[v] = st
	}
	return out, nil
}

// Text is the status for people, such as "copy on b, 12s old".
func (s StandbyStatus) Text(now time.Time) string {
	if s.CopiedAt.IsZero() {
		if s.Reason != "" {
			return "no copy on " + s.Node + ": " + s.Reason
		}
		return "first copy to " + s.Node + " is under way"
	}
	t := fmt.Sprintf("copy on %s, %s old", s.Node, max(now.Sub(s.CopiedAt), 0).Round(time.Second))
	if s.UsedBytes != nil {
		t += ", " + ApproxBytes(int64(*s.UsedBytes))
	}
	if s.Late && s.Reason != "" {
		t += ": " + s.Reason
	}
	if s.Failover == "automatic" {
		t += ", automatic failover"
	}
	return t
}

// StandbyRole returns the standby node of a volume if node has the role for it
// now, or "".
func (m *Master) StandbyRole(node, name, role string, now time.Time) (string, error) {
	tasks, err := m.StandbyTasks(node, now)
	if err != nil {
		return "", err
	}
	if !slices.ContainsFunc(tasks, func(t StandbyTask) bool { return t.Volume == name && t.Role == role }) {
		return "", nil
	}
	if role != StandbySend {
		return node, nil
	}
	recs, err := m.standbys()
	return recs[name].target(node), err
}
