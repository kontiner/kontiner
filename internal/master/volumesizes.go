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
	"github.com/savana-id/kontiner/internal/quantity"
	"github.com/savana-id/kontiner/internal/store"
)

const (
	// DefaultInstanceStorage is what an instance may write outside its volumes
	// in a Box with a limit on storage, unless its workload says otherwise.
	DefaultInstanceStorage = 1 << 30
	// defaultVolumeSize is the smallest size that a volume without one gets
	// when its Box has a limit on storage.
	defaultVolumeSize = 1 << 30
	// nearlyFull is the part of its size at which a volume is warned about.
	nearlyFull = 0.85
	// measureFor is how long a node counts its volumes after a request that
	// nothing followed up.
	measureFor = time.Hour
)

// ErrMeasuring means that a node counts what a volume holds; try again soon.
var ErrMeasuring = errors.New("measuring volumes")

// ErrNotMeasured means that a volume has no size, and nothing can count it.
var ErrNotMeasured = errors.New("cannot measure a volume")

// volumeSize is the most that a volume may hold, 0 for no limit. The manifest
// asks for it, and the master keeps it here, so that a rollback to an earlier
// revision does not make a volume smaller.
type volumeSize struct {
	Bytes     int64     `json:"bytes"`
	UpdatedBy string    `json:"updatedBy,omitempty"`
	UpdatedAt time.Time `json:"updatedAt"`
}

const volumeSizePrefix = "volumesize/"

func volumeMeasureKey(node string) string { return "volumemeasure/" + node }

// volumeSizes are the recorded sizes by volume, with 0 for one whose limit was
// removed.
func (m *Master) volumeSizes() (map[string]int64, error) {
	items, err := m.KV.List(volumeSizePrefix)
	if err != nil {
		return nil, err
	}
	out := map[string]int64{}
	for k, it := range items {
		var v volumeSize
		if err := json.Unmarshal(it.Value, &v); err != nil {
			return nil, fmt.Errorf("size of volume %s: %w", strings.TrimPrefix(k, volumeSizePrefix), err)
		}
		out[strings.TrimPrefix(k, volumeSizePrefix)] = v.Bytes
	}
	return out, nil
}

func (m *Master) setVolumeSizes(sizes map[string]int64, caller string, now time.Time) error {
	for _, name := range slices.Sorted(maps.Keys(sizes)) {
		raw, _ := json.Marshal(volumeSize{Bytes: sizes[name], UpdatedBy: caller, UpdatedAt: now.UTC()})
		if _, err := m.KV.Put(volumeSizePrefix+name, raw, -1); err != nil {
			return err
		}
	}
	if len(sizes) > 0 {
		m.notifyAll() // the workers apply them
	}
	return nil
}

// checkStorage returns the sizes of volumes that recording next changes. It
// refuses, as an invalid manifest, one that makes a volume smaller (strict),
// and with limits one that is over the limits of the Box.
func (m *Master) checkStorage(cur, next *manifest.Bundle, l BoxLimits, strict, limits bool) (map[string]int64, error) {
	sizes, err := m.volumeSizes()
	if err != nil {
		return nil, err
	}
	set, unsized := map[string]int64{}, []string{}
	var problems []string
	for _, mb := range next.Members {
		if mb.Kind != "Volume" {
			continue
		}
		was, known := sizes[mb.Name]
		switch mb.Size {
		case "":
			if l.Storage != "" && was == 0 {
				unsized = append(unsized, mb.Name)
			}
		case manifest.SizeNone:
			switch {
			case l.Storage == "":
				if known && was != 0 {
					set[mb.Name] = 0
				}
			case strict:
				problems = append(problems, fmt.Sprintf("volume %q: size none is not possible in a Box with a limit on storage", mb.Name))
			case was == 0:
				unsized = append(unsized, mb.Name)
			}
		default:
			want, err := quantity.ParseMemoryBytes(mb.Size)
			switch {
			case err != nil:
				problems = append(problems, err.Error())
			case want < was && strict:
				problems = append(problems, fmt.Sprintf("volume %q can only grow: its size is %s, not %s", mb.Name, MemText(was), mb.Size))
			case want > was:
				set[mb.Name] = want
			}
		}
	}
	if len(problems) > 0 {
		return nil, &manifest.Error{Problems: problems}
	}
	if len(unsized) > 0 && limits {
		more, err := m.sizesFor(unsized, sizes, time.Now())
		if errors.Is(err, ErrMeasuring) || errors.Is(err, ErrNotMeasured) {
			if strict {
				return nil, &manifest.Error{Problems: []string{err.Error()}}
			}
			err = nil // a repair does not wait for it
		}
		if err != nil {
			return nil, err
		}
		maps.Copy(set, more)
	}
	if limits {
		after := maps.Clone(sizes)
		maps.Copy(after, set)
		if err := l.check(cur, next, sizes, after); err != nil {
			return nil, err
		}
	}
	return set, nil
}

// sizesFor gives a size to those of the volumes that have none: what they hold
// and a fifth more, at least defaultVolumeSize. A node that does not count its
// volumes is asked to (ErrMeasuring).
func (m *Master) sizesFor(volumes []string, sizes map[string]int64, now time.Time) (map[string]int64, error) {
	_, nodes, err := m.nodeMap()
	if err != nil {
		return nil, err
	}
	out := map[string]int64{}
	var waiting []string
	for _, v := range volumes {
		if sizes[v] > 0 {
			continue
		}
		var used uint64
		for _, n := range nodes {
			if !n.HasVolume(v) {
				continue
			}
			if ok, why := n.Live(now, HeartbeatGrace); !ok {
				return nil, fmt.Errorf("%w: %q is on %s (%s); give it a size in the manifest", ErrNotMeasured, v, n.Name, why)
			}
			u := n.VolumeUsage[v]
			switch {
			case u.UsedBytes != nil:
				used = max(used, *u.UsedBytes)
			case !n.HasFeature(cluster.FeatureStorageLimits):
				return nil, fmt.Errorf("%w: %q is on %s, whose agent is too old or whose volumes are not on Btrfs; give it a size in the manifest", ErrNotMeasured, v, n.Name)
			default:
				if _, err := m.KV.Put(volumeMeasureKey(n.Name), []byte(now.UTC().Format(time.RFC3339)), -1); err != nil {
					return nil, err
				}
				m.notifyAll()
				waiting = append(waiting, fmt.Sprintf("%q on %s", v, n.Name))
			}
		}
		const mib = 1 << 20
		size := (int64(used) + int64(used)/5 + mib - 1) / mib * mib
		out[v] = max(size, defaultVolumeSize)
	}
	if len(waiting) > 0 {
		return nil, fmt.Errorf("%w: %s; try again in a moment, or give it a size in the manifest", ErrMeasuring, strings.Join(waiting, ", "))
	}
	return out, nil
}

// NodeVolumeSizes are the sizes of the volumes on a node, and whether it must
// count what they hold although none has a size.
func (m *Master) NodeVolumeSizes(n cluster.Node, now time.Time) (map[string]int64, bool, error) {
	sizes, err := m.volumeSizes()
	if err != nil {
		return nil, false, err
	}
	maps.DeleteFunc(sizes, func(v string, _ int64) bool { return !n.HasVolume(v) })
	it, err := m.KV.Get(volumeMeasureKey(n.Name))
	if errors.Is(err, store.ErrNotFound) {
		return sizes, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	at, err := time.Parse(time.RFC3339, string(it.Value))
	return sizes, err == nil && now.Sub(at) < measureFor, nil
}

// volumeWarnings are what an operator should know about volumes: they are
// nearly full, their size is not applied, or their standby copy is old.
func (m *Master) volumeWarnings(volumes []string) ([]string, error) {
	if len(volumes) == 0 {
		return nil, nil
	}
	sizes, err := m.volumeSizes()
	if err != nil {
		return nil, err
	}
	byName, nodes, err := m.nodeMap()
	if err != nil {
		return nil, err
	}
	now := time.Now()
	standbys, err := m.standbyStatus(byName, now)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, v := range volumes {
		if st, ok := standbys[v]; ok && st.Late {
			out = append(out, fmt.Sprintf("volume %s has no current standby copy: %s", v, st.Text(now)))
		}
		if st, ok := standbys[v]; ok && st.Failover == "blocked" {
			out = append(out, fmt.Sprintf("volume %s would not fail over by itself now: %s", v, st.FailoverReason))
		}
		for _, n := range nodes {
			if !n.HasVolume(v) {
				continue
			}
			u := n.VolumeUsage[v]
			limit := sizes[v]
			if u.LimitBytes != nil { // also one that was set by hand
				limit = int64(*u.LimitBytes)
			}
			if limit > 0 && u.UsedBytes != nil && float64(*u.UsedBytes) >= nearlyFull*float64(limit) {
				out = append(out, fmt.Sprintf("volume %s on %s is %d%% full (%s of %s): once it is full, writes fail",
					v, n.Name, int64(*u.UsedBytes)*100/limit, ApproxBytes(int64(*u.UsedBytes)), ApproxBytes(limit)))
			}
			if sizes[v] > 0 && !n.HasFeature(cluster.FeatureStorageLimits) {
				out = append(out, fmt.Sprintf("volume %s has a size, but %s cannot apply it: its agent is too old, or its volumes are not on Btrfs", v, n.Name))
			}
		}
	}
	return out, nil
}

// instanceStorage is what one instance may write outside its volumes.
func instanceStorage(s manifest.WorkloadSpec) int64 {
	if n, err := quantity.ParseMemoryBytes(s.Resources.Limits.Storage); err == nil {
		return n
	}
	return DefaultInstanceStorage
}

func sizesText(sizes map[string]int64) string {
	var out []string
	for _, v := range slices.Sorted(maps.Keys(sizes)) {
		out = append(out, v+" "+MemText(sizes[v]))
	}
	return strings.Join(out, ", ")
}

// ApproxBytes writes bytes for people, with one decimal.
func ApproxBytes(n int64) string {
	switch {
	case n >= 1<<30:
		return fmt.Sprintf("%.1fGi", float64(n)/(1<<30))
	case n >= 1<<20:
		return fmt.Sprintf("%.1fMi", float64(n)/(1<<20))
	}
	return fmt.Sprintf("%dKi", n>>10)
}
