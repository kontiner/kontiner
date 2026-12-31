package agent

import (
	"context"
	"fmt"
	"io"
	"sort"

	"github.com/savana-id/kontiner/internal/cluster"
	"github.com/savana-id/kontiner/internal/volume"
)

// LocalVolumes creates the volumes the master asks this node to hold
// (kt volume create) and lists the ones it holds for the status
// report, which is what the scheduler places stateful instances by.
type LocalVolumes struct {
	Store volume.Store
	Node  string
	// Measure replaces Store.Usage in tests.
	Measure func(name string) (cluster.VolumeUsage, error)
	// Quotas limits how much the volumes may hold. Nil where nothing can.
	Quotas interface {
		Limit(ctx context.Context, path string, bytes int64) error
		Count(ctx context.Context, path string) error
	}
}

// Limit applies the sizes that the master gives, 0 for no limit, and leaves
// every other volume alone. With count it only makes sure that the use of the
// volumes is counted.
func (l *LocalVolumes) Limit(ctx context.Context, sizes map[string]int64, count bool) (errs []string) {
	if l.Quotas == nil || len(sizes) == 0 && !count {
		return nil
	}
	names, err := l.Names()
	if err != nil {
		return []string{fmt.Sprintf("size of volumes: %v", err)}
	}
	for _, name := range names {
		err = nil
		if count { // also one whose limit was removed
			err = l.Quotas.Count(ctx, l.Store.Path(name))
		}
		if bytes, ok := sizes[name]; ok && err == nil {
			err = l.Quotas.Limit(ctx, l.Store.Path(name), bytes)
		}
		if err != nil {
			errs = append(errs, fmt.Sprintf("size of volume %s: %v", name, err))
		}
	}
	return errs
}

// Names lists the volumes on this node. A copy received by a move whose
// ownership commit is not confirmed yet is not the volume, so it is left out.
func (l *LocalVolumes) Names() ([]string, error) {
	vs, err := l.Store.List()
	if err != nil {
		return nil, err
	}
	out := []string{}
	for _, v := range vs {
		if v.PendingMove == "" {
			out = append(out, v.Name)
		}
	}
	sort.Strings(out)
	return out, nil
}

// Usage measures the named volumes. One that cannot be measured is left out:
// it is not known, which is not the same as empty.
func (l *LocalVolumes) Usage(names []string) map[string]cluster.VolumeUsage {
	measure := l.Measure
	if measure == nil {
		measure = l.Store.Usage
	}
	out := map[string]cluster.VolumeUsage{}
	for _, name := range names {
		if u, err := measure(name); err == nil {
			out[name] = u
		}
	}
	return out
}

// Ensure creates each requested volume this node lacks. It reports whether
// it created any.
func (l *LocalVolumes) Ensure(ctx context.Context, names []string, log io.Writer) (bool, []string) {
	var created bool
	var errs []string
	for _, name := range names {
		if l.Store.Exists(name) {
			continue
		}
		if _, err := l.Store.CreateUnprepared(ctx, name, l.Node); err != nil {
			errs = append(errs, fmt.Sprintf("create volume %s: %v", name, err))
			continue
		}
		created = true
		if log != nil {
			fmt.Fprintf(log, "worker: created volume %s\n", name)
		}
	}
	return created, errs
}
