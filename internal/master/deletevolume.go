package master

import (
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/savana-id/kontiner/internal/store"
	"github.com/savana-id/kontiner/internal/volume"
)

const deletedPrefix = "retiredvolume/"

type VolumeDeletion struct {
	Name      string    `json:"name"`
	Node      string    `json:"node"`
	ID        string    `json:"id"`
	Caller    string    `json:"caller"`
	Completed bool      `json:"completed,omitempty"`
	Requested time.Time `json:"requested"`
}

var ErrVolumeBusy = errors.New("volume is referenced, moving, replicated, or not uniquely identified")

// DeleteVolume retires a name permanently. A delayed worker must never
// delete a different copy that happens to have the same name.
func (m *Master) DeleteVolume(name, caller string, now time.Time) error {
	if !volume.ValidName(name) {
		return ErrInvalidVolume
	}
	m.limits.Lock()
	defer m.limits.Unlock()
	if _, err := m.KV.Get(deletedPrefix + name); err == nil {
		return nil
	} else if !errors.Is(err, store.ErrNotFound) {
		return err
	}
	held, err := m.RestoreHoldActive()
	if err != nil {
		return err
	}
	if held {
		return ErrVolumeBusy
	}
	boxes, err := m.boxRecords()
	if err != nil {
		return err
	}
	for _, b := range boxes {
		if slices.Contains(b.Bundle.Volumes, name) {
			return ErrVolumeBusy
		}
	}
	all, _, err := m.assignments()
	if err != nil {
		return err
	}
	for _, a := range all {
		for _, v := range a.Spec.Volumes {
			if v.Name == name {
				return ErrVolumeBusy
			}
		}
	}
	st, err := m.standbys()
	if err != nil {
		return err
	}
	if st[name].Node != "" || st[name].Failover != nil {
		return ErrVolumeBusy
	}
	nodes, err := m.Nodes.List()
	if err != nil {
		return err
	}
	var node string
	for _, n := range nodes {
		if n.HasVolume(name) {
			if node != "" || n.Fenced {
				return ErrVolumeBusy
			}
			node = n.Name
		}
		tasks, e := m.MoveTasks(n.Name)
		if e != nil {
			return e
		}
		for _, task := range tasks {
			if task.Volume == name {
				return ErrVolumeBusy
			}
		}
	}
	if node == "" {
		return store.ErrNotFound
	}
	ids, err := m.KV.Get("volumeids/" + node)
	if err != nil {
		return ErrVolumeBusy
	}
	var byName map[string]string
	if json.Unmarshal(ids.Value, &byName) != nil || byName[name] == "" {
		return ErrVolumeBusy
	}
	raw, _ := json.Marshal(VolumeDeletion{Name: name, ID: byName[name], Node: node, Caller: caller, Requested: now.UTC()})
	if _, err = m.KV.Put(deletedPrefix+name, raw, 0); err == nil {
		m.changes.bump()
	}
	return err
}

func (m *Master) VolumeDeletions(node string) (map[string]string, error) {
	items, err := listJSON[VolumeDeletion](m.KV, deletedPrefix)
	if err != nil {
		return nil, err
	}
	out := map[string]string{}
	for name, v := range items {
		if v.Node == node && !v.Completed {
			out[name] = v.ID
		}
	}
	return out, nil
}

// ConfirmVolumeDeletion accepts only the acknowledgement for this exact copy.
// Keep the tombstone so a delayed create cannot resurrect the volume.
func (m *Master) ConfirmVolumeDeletion(node, name, id string) error {
	if !volume.ValidName(name) || id == "" {
		return ErrInvalidVolume
	}
	m.limits.Lock()
	defer m.limits.Unlock()
	key := deletedPrefix + name
	it, err := m.KV.Get(key)
	if err != nil {
		return err
	}
	var d VolumeDeletion
	if err = json.Unmarshal(it.Value, &d); err != nil {
		return err
	}
	if d.Node != node || d.ID != id {
		return ErrVolumeBusy
	}
	if d.Completed {
		return nil
	}
	for _, k := range []string{volumeRequestKey(name), volumeSizePrefix + name} {
		if err = m.KV.Delete(k, -1); err != nil && !errors.Is(err, store.ErrNotFound) {
			return err
		}
	}
	d.Completed = true
	raw, _ := json.Marshal(d)
	_, err = m.KV.Put(key, raw, it.Revision)
	return err
}

func (m *Master) ReportVolumeIDs(node string, ids map[string]string) error {
	m.limits.Lock()
	defer m.limits.Unlock()
	return updateJSON(m.KV, "volumeids/"+node, func(current *map[string]string) bool {
		if maps.Equal(*current, ids) {
			return false
		}
		*current = ids
		return true
	})
}
