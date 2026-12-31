package master

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/savana-id/kontiner/internal/cluster"
	"github.com/savana-id/kontiner/internal/manifest"
	"github.com/savana-id/kontiner/internal/quantity"
	"github.com/savana-id/kontiner/internal/store"
)

// BoxLimits is the most CPU and memory that a Box may ask for. It is stored
// apart from the Box's revisions, so an apply, a rollback, or a delete does
// not change it. An empty value is no limit.
type BoxLimits struct {
	CPU       string    `json:"cpu,omitempty"`
	Memory    string    `json:"memory,omitempty"`
	UpdatedBy string    `json:"updatedBy,omitempty"`
	UpdatedAt time.Time `json:"updatedAt,omitzero"`
}

// BoxLimitsChange changes the values that are not nil; "" removes one.
type BoxLimitsChange struct {
	CPU    *string `json:"cpu,omitempty"`
	Memory *string `json:"memory,omitempty"`
}

// BoxLimitsStatus is a Box's limits next to what its desired revision needs.
type BoxLimitsStatus struct {
	BoxLimits
	// Needed adds up the limits of the workloads at their largest number of
	// replicas, and of one run of each CronJob.
	Needed cluster.Resources `json:"needed"`
	// Unenforced are the workloads that have no CPU limit yet, although the
	// Box has one: nothing slows them down until their manifest changes.
	Unenforced []string `json:"unenforced,omitempty"`
}

// ErrBoxLimit means that a Box needs more than its limit.
var ErrBoxLimit = errors.New("over the limit of the Box")

// ErrInvalidLimit means that a limit is not a quantity above 0.
var ErrInvalidLimit = errors.New("invalid limit")

func boxLimitsKey(box string) string { return "boxlimits/" + box }

func (m *Master) boxLimits(box string) (BoxLimits, error) {
	var l BoxLimits
	it, err := m.KV.Get(boxLimitsKey(box))
	if errors.Is(err, store.ErrNotFound) {
		return l, nil
	}
	if err != nil {
		return l, err
	}
	return l, json.Unmarshal(it.Value, &l)
}

// GetBoxLimits returns the limits of a Box, which may not exist yet.
func (m *Master) GetBoxLimits(box string) (BoxLimitsStatus, error) {
	l, err := m.boxLimits(box)
	if err != nil {
		return BoxLimitsStatus{}, err
	}
	rec, _, err := m.getBox(box)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return BoxLimitsStatus{}, err
	}
	return limitsStatus(l, &rec.Bundle), nil
}

func limitsStatus(l BoxLimits, b *manifest.Bundle) BoxLimitsStatus {
	st := BoxLimitsStatus{BoxLimits: l, Needed: boxNeeds(b)}
	if l.CPU != "" {
		for _, w := range b.Workloads {
			if w.Spec.Resources.Limits.CPU == "" {
				st.Unenforced = append(st.Unenforced, w.Name)
			}
		}
		for _, c := range b.CronJobs {
			if c.Spec.Job.Resources.Limits.CPU == "" {
				st.Unenforced = append(st.Unenforced, c.Name)
			}
		}
	}
	return st
}

// SetBoxLimits changes the limits of a Box, also of one that does not exist
// yet. It changes nothing that runs, and refuses a limit below what the
// desired revision needs (ErrBoxLimit).
func (m *Master) SetBoxLimits(box string, ch BoxLimitsChange, caller string, now time.Time) (BoxLimitsStatus, error) {
	if !manifest.ValidName(box) {
		return BoxLimitsStatus{}, fmt.Errorf("%w: %q is not a Box name", ErrInvalidLimit, box)
	}
	for _, v := range []struct {
		name  string
		value *string
		parse func(string) (int64, error)
	}{{"cpu", ch.CPU, quantity.ParseCPUMillis}, {"memory", ch.Memory, quantity.ParseMemoryBytes}} {
		if v.value == nil || *v.value == "" {
			continue
		}
		if n, err := v.parse(*v.value); err != nil || n <= 0 {
			return BoxLimitsStatus{}, fmt.Errorf("%w: %s %q must be a quantity above 0", ErrInvalidLimit, v.name, *v.value)
		}
	}
	m.limits.Lock()
	defer m.limits.Unlock()
	l, err := m.boxLimits(box)
	if err != nil {
		return BoxLimitsStatus{}, err
	}
	if ch.CPU != nil {
		l.CPU = *ch.CPU
	}
	if ch.Memory != nil {
		l.Memory = *ch.Memory
	}
	rec, _, err := m.getBox(box)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return BoxLimitsStatus{}, err
	}
	if over := l.exceeded(boxNeeds(&rec.Bundle), cluster.Resources{}); len(over) > 0 {
		return BoxLimitsStatus{}, fmt.Errorf("%w: revision %d already needs more: %s", ErrBoxLimit, rec.Revision, strings.Join(over, "; "))
	}
	l.UpdatedBy, l.UpdatedAt = caller, now.UTC()
	if l.CPU == "" && l.Memory == "" {
		l = BoxLimits{}
		err = m.KV.Delete(boxLimitsKey(box), -1)
		if errors.Is(err, store.ErrNotFound) {
			err = nil
		}
	} else {
		raw, _ := json.Marshal(l)
		_, err = m.KV.Put(boxLimitsKey(box), raw, -1)
	}
	return limitsStatus(l, &rec.Bundle), err
}

// workloadNeeds is what one instance may use. Without a limit, the worker caps
// memory at the request, and withDefaultCPULimits does so for CPU.
func workloadNeeds(s manifest.WorkloadSpec) cluster.Resources {
	req, lim := amounts(s.Resources.Requests), amounts(s.Resources.Limits)
	if lim.CPUMillis == 0 {
		lim.CPUMillis = req.CPUMillis
	}
	if lim.MemBytes == 0 {
		lim.MemBytes = req.MemBytes
	}
	return lim
}

// boxNeeds is the most that b's instances may use together. The extra
// instances of a rollout do not count, and a CronJob counts for one run.
func boxNeeds(b *manifest.Bundle) cluster.Resources {
	var sum cluster.Resources
	add := func(s manifest.WorkloadSpec, n int) {
		r := workloadNeeds(s)
		sum.CPUMillis += r.CPUMillis * int64(n)
		sum.MemBytes += r.MemBytes * int64(n)
	}
	for _, w := range b.Workloads {
		n := w.Spec.Replicas
		if sc, ok := w.Spec.Autoscale(); ok {
			n = max(n, sc.MaxReplicas)
		}
		add(w.Spec, n)
	}
	for _, c := range b.CronJobs {
		add(c.Spec.Job, 1)
	}
	return sum
}

// exceeded says which limits need is over, unless it is no more than had: a
// Box that is over its limit can still be repaired, moved, and made smaller.
func (l BoxLimits) exceeded(need, had cluster.Resources) []string {
	var out []string
	check := func(name, limit string, n, before, most int64, text func(int64) string) {
		if limit != "" && n > most && n > before {
			out = append(out, fmt.Sprintf("%s: needs %s, the limit is %s, %s is left beside the current revision",
				name, text(n), text(most), text(max(0, most-before))))
		}
	}
	most := amounts(manifest.ResourceList{CPU: l.CPU, Memory: l.Memory})
	check("cpu", l.CPU, need.CPUMillis, had.CPUMillis, most.CPUMillis, CPUText)
	check("memory", l.Memory, need.MemBytes, had.MemBytes, most.MemBytes, MemText)
	return out
}

// check refuses, as an invalid manifest, a next that needs more than
// the Box may use.
func (l BoxLimits) check(cur, next *manifest.Bundle) error {
	over := l.exceeded(boxNeeds(next), boxNeeds(cur))
	if len(over) == 0 {
		return nil
	}
	for i, o := range over {
		over[i] = "Box " + strconv.Quote(next.Box) + " is over its limit: " + o
	}
	over = append(over, "a workload counts with its limits at its largest number of replicas (scaling.maxReplicas, at least 2 unless scaling.mode is manual); an operator can change the limit with kt box limit")
	return &manifest.Error{Problems: over}
}

// CheckBoxLimits refuses, as an invalid manifest, a bundle that needs more
// than its Box may use.
func (m *Master) CheckBoxLimits(b *manifest.Bundle) error {
	l, err := m.boxLimits(b.Box)
	if err != nil || l.CPU == "" && l.Memory == "" {
		return err
	}
	rec, _, err := m.getBox(b.Box)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return err
	}
	if b, err = m.withAgents(b); err != nil {
		return err
	}
	return l.check(&rec.Bundle, b)
}

// withDefaultCPULimits gives the workloads of b that have no CPU limit one
// equal to their request, when the Box has a limit on CPU. A workload that is
// still as in cur is left alone, so a repair, a drain, or a change of another
// workload does not replace its instances.
func (l BoxLimits) withDefaultCPULimits(cur, b *manifest.Bundle) *manifest.Bundle {
	if l.CPU == "" {
		return b
	}
	same := func(a, b manifest.WorkloadSpec) bool {
		a.Replicas = b.Replicas
		x, _ := json.Marshal(a)
		y, _ := json.Marshal(b)
		return bytes.Equal(x, y)
	}
	out := *b
	out.Workloads, out.CronJobs = slices.Clone(b.Workloads), slices.Clone(b.CronJobs)
	for i, w := range out.Workloads {
		was := slices.IndexFunc(cur.Workloads, func(o manifest.Named[manifest.WorkloadSpec]) bool { return o.Name == w.Name })
		if w.Spec.Resources.Limits.CPU == "" && (was < 0 || !same(cur.Workloads[was].Spec, w.Spec)) {
			out.Workloads[i].Spec.Resources.Limits.CPU = w.Spec.Resources.Requests.CPU
		}
	}
	for i, c := range out.CronJobs { // a run is new every time
		if r := &out.CronJobs[i].Spec.Job.Resources; r.Limits.CPU == "" {
			r.Limits.CPU = c.Spec.Job.Resources.Requests.CPU
		}
	}
	return &out
}

// CPUText writes millicores as a manifest does.
func CPUText(millis int64) string {
	if millis%1000 == 0 {
		return strconv.FormatInt(millis/1000, 10)
	}
	return strconv.FormatInt(millis, 10) + "m"
}

// MemText writes bytes as a manifest does.
func MemText(n int64) string {
	for _, u := range []struct {
		name string
		size int64
	}{{"Gi", 1 << 30}, {"Mi", 1 << 20}, {"Ki", 1 << 10}} {
		if n >= u.size && n%u.size == 0 {
			return strconv.FormatInt(n/u.size, 10) + u.name
		}
	}
	return strconv.FormatInt(n, 10)
}
