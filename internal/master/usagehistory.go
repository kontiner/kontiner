package master

import (
	"encoding/json"
	"errors"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/savana-id/kontiner/internal/cluster"
	"github.com/savana-id/kontiner/internal/manifest"
	"github.com/savana-id/kontiner/internal/store"
	"github.com/savana-id/kontiner/internal/vertical"
)

// The history that recommendations for CPU and memory are made from: a sample
// for each workload every usagePeriod, for usageWindow.
const (
	usagePeriod = 30 * time.Minute
	usageWindow = 7 * 24 * time.Hour
)

var usagePolicy = vertical.Policy{Window: usageWindow, MinSamples: 40}

// usageSample is what the busiest instance of a workload used in one period.
// The names are short because each workload has hundreds of them.
type usageSample struct {
	End       int64   `json:"t"`           // Unix seconds
	CPUMillis int64   `json:"c"`           // average over the period
	MemMiB    uint64  `json:"m"`           // highest
	Throttled float64 `json:"h,omitempty"` // average
	OOMKills  uint64  `json:"o,omitempty"`
}

// usageHistory is kept outside the Box, under "usage/BOX/WORKLOAD".
type usageHistory struct {
	// Limits are those that the samples were measured with. Being throttled or
	// killed says nothing about other limits.
	Limits  cluster.Resources `json:"limits"`
	Samples []usageSample     `json:"samples"`
}

func usagePrefix(box string) string { return "usage/" + box + "/" }

// usageMeter adds up the current period in memory. A master that restarts
// loses that period, not the ones before it.
type usageMeter struct {
	mu        sync.Mutex
	since     time.Time
	workloads map[string]map[string]*usageSum // by hpaKey, then instance
}

type usageSum struct {
	last           time.Time // of the last report that was counted
	n              int
	cpu, throttled float64
	mem            uint64
}

// ObserveUsage counts what the workers reported, and at the end of a period
// keeps it and renews the recommendations. It covers every workload, but not
// the runs of CronJobs.
func (m *Master) ObserveUsage(now time.Time) error {
	if m.Vertical == nil {
		return nil
	}
	boxes, err := m.boxRecords()
	if err != nil {
		return err
	}
	all, _, err := m.assignments()
	if err != nil {
		return err
	}
	u := &m.usageMeter
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.workloads == nil {
		u.workloads, u.since = map[string]map[string]*usageSum{}, now
	}
	for _, a := range all {
		s := a.Status
		if a.Job != "" || a.Stop || s == nil || s.CPUCores == nil || s.WorkingSetBytes == nil || now.Sub(s.ReportedAt) > HeartbeatGrace {
			continue
		}
		key := hpaKey(a.Box, a.Workload)
		if u.workloads[key] == nil {
			u.workloads[key] = map[string]*usageSum{}
		}
		sum := u.workloads[key][a.InstanceID]
		if sum == nil {
			sum = &usageSum{}
			u.workloads[key][a.InstanceID] = sum
		}
		if !s.ReportedAt.After(sum.last) {
			continue
		}
		sum.last = s.ReportedAt
		sum.n++
		sum.cpu += *s.CPUCores
		sum.throttled += s.Throttled
		sum.mem = max(sum.mem, *s.WorkingSetBytes)
	}

	ended := now.Sub(u.since) >= usagePeriod
	known := map[string]vertical.Resources{}
	for _, s := range m.Vertical.Statuses() {
		known[s.Workload] = s.Current
	}
	var ooms map[string]*OOMKill
	if ended {
		if ooms, err = m.lastOOMs(); err != nil {
			return err
		}
	}
	live := map[string]bool{}
	var errs []error
	for _, rec := range boxes {
		for _, w := range rec.Bundle.Workloads {
			key := hpaKey(rec.Name, w.Name)
			live[key] = true
			cur := currentResources(w.Spec)
			if was, ok := known[key]; ok && was == cur && !ended {
				continue
			}
			var add *usageSample
			if ended {
				killed := uint64(0)
				if k := ooms[key]; k != nil && k.ReportedAt.After(u.since) {
					killed = 1
				}
				add = periodSample(u.workloads[key], killed, now)
			}
			if err := m.recommend(key, cur, add, now); err != nil {
				errs = append(errs, err)
			}
		}
	}
	for key := range known {
		if !live[key] {
			m.Vertical.Forget(key)
		}
	}
	if ended {
		u.workloads, u.since = map[string]map[string]*usageSum{}, now
		errs = append(errs, m.forgetUsage("usage/", live))
	}
	return errors.Join(errs...)
}

// periodSample is nil when nothing was measured.
func periodSample(instances map[string]*usageSum, killed uint64, now time.Time) *usageSample {
	if len(instances) == 0 {
		return nil
	}
	s := usageSample{End: now.Unix(), OOMKills: killed}
	for _, i := range instances {
		n := float64(i.n)
		s.CPUMillis = max(s.CPUMillis, int64(math.Ceil(i.cpu/n*1000)))
		s.MemMiB = max(s.MemMiB, (i.mem+1<<20-1)>>20)
		s.Throttled = max(s.Throttled, math.Round(i.throttled/n*1000)/1000)
	}
	return &s
}

// currentResources are what a replica may use now. Without a memory limit its
// request is the cap.
func currentResources(s manifest.WorkloadSpec) vertical.Resources {
	cur := vertical.Resources{Requests: amounts(s.Resources.Requests), Limits: amounts(s.Resources.Limits)}
	if cur.Limits.MemBytes == 0 {
		cur.Limits.MemBytes = cur.Requests.MemBytes
	}
	return cur
}

// recommend adds a sample, if there is one, to the history of a workload, and
// puts the recommendation from it on the board.
func (m *Master) recommend(key string, cur vertical.Resources, add *usageSample, now time.Time) error {
	var h usageHistory
	it, err := m.KV.Get("usage/" + key)
	switch {
	case err == nil:
		if err := json.Unmarshal(it.Value, &h); err != nil {
			return err
		}
	case !errors.Is(err, store.ErrNotFound):
		return err
	}
	if h.Limits != cur.Limits {
		for i := range h.Samples {
			if h.Limits.MemBytes != cur.Limits.MemBytes {
				h.Samples[i].OOMKills = 0
			}
			if h.Limits.CPUMillis != cur.Limits.CPUMillis {
				h.Samples[i].Throttled = 0
			}
		}
		h.Limits = cur.Limits
	}
	if add != nil {
		h.Samples = slices.DeleteFunc(append(h.Samples, *add), func(s usageSample) bool {
			return now.Sub(time.Unix(s.End, 0)) > usageWindow
		})
		raw, err := json.Marshal(h)
		if err != nil {
			return err
		}
		if _, err := m.KV.Put("usage/"+key, raw, -1); err != nil {
			return err
		}
	}
	obs := make([]vertical.Observation, len(h.Samples))
	for i, s := range h.Samples {
		obs[i] = vertical.Observation{At: time.Unix(s.End, 0), CPUCores: float64(s.CPUMillis) / 1000,
			MemoryBytes: s.MemMiB << 20, ThrottledRatio: s.Throttled, OOMKills: s.OOMKills}
	}
	m.Vertical.Set(vertical.Status{Workload: key, At: now, Current: cur, Recommendation: vertical.Recommend(usagePolicy, cur, obs, now)})
	return nil
}

// forgetUsage removes the histories under a prefix, except those in keep.
func (m *Master) forgetUsage(prefix string, keep map[string]bool) error {
	items, err := m.KV.List(prefix)
	if err != nil {
		return err
	}
	for _, key := range slices.Sorted(maps.Keys(items)) {
		if keep[strings.TrimPrefix(key, "usage/")] {
			continue
		}
		if err := m.KV.Delete(key, -1); err != nil && !errors.Is(err, store.ErrNotFound) {
			return err
		}
	}
	return nil
}

// ResourceAdvice is what a workload should request, and be limited to, by what
// it used in the last 7 days. Nothing applies it.
type ResourceAdvice struct {
	Requests cluster.Resources `json:"requests"`
	Limits   cluster.Resources `json:"limits"` // 0 is no limit
	// Resize is false when the current values are close enough to keep.
	Resize  bool     `json:"resize"`
	Reasons []string `json:"reasons,omitempty"`
}

// advice returns the recommendation of each workload that has one, by hpaKey.
func (m *Master) advice() map[string]*ResourceAdvice {
	out := map[string]*ResourceAdvice{}
	if m.Vertical == nil {
		return out
	}
	for _, s := range m.Vertical.Statuses() {
		if s.Sufficient {
			out[s.Workload] = &ResourceAdvice{Requests: s.Requests, Limits: s.Limits, Resize: s.Change, Reasons: s.Reasons}
		}
	}
	return out
}
