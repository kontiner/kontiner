package master

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/savana-id/kontiner/internal/cluster"
	"github.com/savana-id/kontiner/internal/manifest"
	"github.com/savana-id/kontiner/internal/quantity"
	"github.com/savana-id/kontiner/internal/store"
	"github.com/savana-id/kontiner/internal/tenant"
)

// BoxLimits is the most CPU, memory and storage that a Box may ask for. It is stored
// apart from the Box's revisions, so an apply, a rollback, or a delete does
// not change it. An empty value is no limit.
type BoxLimits struct {
	CPU       string    `json:"cpu,omitempty"`
	Memory    string    `json:"memory,omitempty"`
	Storage   string    `json:"storage,omitempty"`
	UpdatedBy string    `json:"updatedBy,omitempty"`
	UpdatedAt time.Time `json:"updatedAt,omitzero"`
}

// BoxLimitsChange changes the values that are not nil; "" removes one.
type BoxLimitsChange struct {
	CPU    *string `json:"cpu,omitempty"`
	Memory *string `json:"memory,omitempty"`
	// Storage gives the volumes of the Box that have no size one.
	Storage *string `json:"storage,omitempty"`
}

// boxNeed is what the instances and the volumes of a Box may use together.
type boxNeed struct {
	cluster.Resources
	StorageBytes int64 `json:"storageBytes"`
}

// BoxLimitsStatus is a Box's limits next to what its desired revision needs.
type BoxLimitsStatus struct {
	BoxLimits
	// Needed adds up the limits of the workloads at their largest number of
	// replicas, and of one run of each CronJob.
	// Storage is the sizes of its volumes, and what each of those instances
	// may write outside them.
	Needed boxNeed `json:"needed"`
	// Volumes are the sizes of the Box's volumes; one without a size is not
	// among them.
	Volumes map[string]int64 `json:"volumes,omitempty"`
	// UnenforcedStorage are the workloads whose files outside volumes are not
	// limited yet, although the Box has a limit on storage.
	UnenforcedStorage []string `json:"unenforcedStorage,omitempty"`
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
	return m.limitsStatus(l, &rec.Bundle)
}

func (m *Master) limitsStatus(l BoxLimits, b *manifest.Bundle) (BoxLimitsStatus, error) {
	sizes, err := m.volumeSizes()
	if err != nil {
		return BoxLimitsStatus{}, err
	}
	st := BoxLimitsStatus{BoxLimits: l, Needed: boxNeeds(b, sizes), Volumes: map[string]int64{}}
	for _, v := range b.Volumes {
		if n := sizes[v]; n > 0 {
			st.Volumes[v] = n
		}
	}
	if l.Storage != "" {
		for _, w := range b.Workloads {
			if w.Spec.Resources.Limits.Storage == "" {
				st.UnenforcedStorage = append(st.UnenforcedStorage, w.Name)
			}
		}
	}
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
	return st, nil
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
	}{{"cpu", ch.CPU, quantity.ParseCPUMillis}, {"memory", ch.Memory, quantity.ParseMemoryBytes}, {"storage", ch.Storage, quantity.ParseMemoryBytes}} {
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
	if ch.Storage != nil {
		l.Storage = *ch.Storage
	}
	if t := tenant.Owner(box); t != tenant.Default {
		st, e := m.tenantStatus(t, nil, nil)
		if e != nil {
			return BoxLimitsStatus{}, e
		}
		cpu, _ := quantity.ParseCPUMillis(l.CPU)
		mem, _ := quantity.ParseMemoryBytes(l.Memory)
		disk, _ := quantity.ParseMemoryBytes(l.Storage)
		q := st.Quota
		if q.CPUMillis > 0 && cpu > q.CPUMillis || q.MemBytes > 0 && mem > q.MemBytes || q.StorageBytes > 0 && disk > q.StorageBytes {
			return BoxLimitsStatus{}, fmt.Errorf("%w: exceeds tenant quota", ErrBoxLimit)
		}
	}
	rec, _, err := m.getBox(box)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return BoxLimitsStatus{}, err
	}
	sizes, err := m.volumeSizes()
	if err != nil {
		return BoxLimitsStatus{}, err
	}
	set := map[string]int64{}
	if l.Storage != "" {
		if set, err = m.sizesFor(rec.Bundle.Volumes, sizes, now); err != nil {
			return BoxLimitsStatus{}, err
		}
		maps.Copy(sizes, set)
	}
	if over := l.exceeded(boxNeeds(&rec.Bundle, sizes), boxNeed{}); len(over) > 0 {
		msg := strings.Join(over, "; ")
		if ch.Storage != nil && len(set) > 0 {
			msg += "; volumes without a size would get what they hold plus a fifth, at least 1Gi: " + sizesText(set)
		}
		return BoxLimitsStatus{}, fmt.Errorf("%w: revision %d already needs more: %s", ErrBoxLimit, rec.Revision, msg)
	}
	if err := m.setVolumeSizes(set, caller, now); err != nil {
		return BoxLimitsStatus{}, err
	}
	l.UpdatedBy, l.UpdatedAt = caller, now.UTC()
	if l.none() {
		l = BoxLimits{}
		err = m.KV.Delete(boxLimitsKey(box), -1)
		if errors.Is(err, store.ErrNotFound) {
			err = nil
		}
	} else {
		raw, _ := json.Marshal(l)
		_, err = m.KV.Put(boxLimitsKey(box), raw, -1)
	}
	if err != nil {
		return BoxLimitsStatus{}, err
	}
	return m.limitsStatus(l, &rec.Bundle)
}

func (l BoxLimits) none() bool { return l.CPU == "" && l.Memory == "" && l.Storage == "" }

// workloadNeeds is what one instance may use. Without a limit, the worker caps
// memory at the request, and withDefaultLimits does so for CPU.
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
func boxNeeds(b *manifest.Bundle, sizes map[string]int64) boxNeed {
	var sum boxNeed
	for _, v := range b.Volumes {
		sum.StorageBytes += sizes[v]
	}
	add := func(s manifest.WorkloadSpec, n int) {
		r := workloadNeeds(s)
		sum.CPUMillis += r.CPUMillis * int64(n)
		sum.MemBytes += r.MemBytes * int64(n)
		sum.StorageBytes += instanceStorage(s) * int64(n)
	}
	for _, w := range b.Workloads {
		n := w.Spec.Replicas
		if sc, ok := b.Autoscale(w); ok {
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
func (l BoxLimits) exceeded(need, had boxNeed) []string {
	var out []string
	check := func(name, limit string, n, before, most int64, text func(int64) string) {
		if limit != "" && n > most && n > before {
			s := fmt.Sprintf("%s: needs %s, the limit is %s", name, text(n), text(most))
			if before > 0 {
				s += fmt.Sprintf(", %s is left beside the current revision", text(max(0, most-before)))
			}
			out = append(out, s)
		}
	}
	most := amounts(manifest.ResourceList{CPU: l.CPU, Memory: l.Memory})
	check("cpu", l.CPU, need.CPUMillis, had.CPUMillis, most.CPUMillis, CPUText)
	check("memory", l.Memory, need.MemBytes, had.MemBytes, most.MemBytes, MemText)
	storage, _ := quantity.ParseMemoryBytes(l.Storage)
	check("storage", l.Storage, need.StorageBytes, had.StorageBytes, storage, MemText)
	return out
}

// check refuses, as an invalid manifest, a next that needs more than
// the Box may use.
func (l BoxLimits) check(cur, next *manifest.Bundle, sizes, nextSizes map[string]int64) error {
	over := l.exceeded(boxNeeds(next, nextSizes), boxNeeds(cur, sizes))
	if len(over) == 0 {
		return nil
	}
	for i, o := range over {
		over[i] = "Box " + strconv.Quote(next.Box) + " is over its limit: " + o
	}
	over = append(over, "a workload counts with its limits at its largest number of replicas (scaling.maxReplicas, at least 2 unless scaling.mode is manual); storage is the sizes of the volumes, and 1Gi for each instance that sets no resources.limits.storage; an operator can change the limit with kt box limit")
	return &manifest.Error{Problems: over}
}

// CheckBoxLimits refuses, as an invalid manifest, a bundle that needs more
// than its Box may use.
//
// strict: b comes from a manifest, and may not make a volume smaller. Without
// it, as in a rollback, a volume keeps its size.
func (m *Master) CheckBoxLimits(b *manifest.Bundle, strict bool) error {
	l, err := m.boxLimits(b.Box)
	if err != nil {
		return err
	}
	rec, _, err := m.getBox(b.Box)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return err
	}
	if b, err = m.withAgents(b); err != nil {
		return err
	}
	rec.Name = b.Box
	was, err := m.withGlobalCounts(rec, &rec.Bundle)
	if err != nil {
		return err
	}
	if b, err = m.withGlobalCounts(rec, b); err != nil {
		return err
	}
	_, err = m.checkStorage(was, b, l, strict, true)
	return err
}

// withDefaultLimits gives the workloads of b that have no CPU limit one
// equal to their request, when the Box has a limit on CPU, and those without
// one on storage DefaultInstanceStorage, when it has a limit on storage. A workload that is
// still as in cur is left alone, so a repair, a drain, or a change of another
// workload does not replace its instances.
func (l BoxLimits) withDefaultLimits(cur, b *manifest.Bundle) *manifest.Bundle {
	if l.CPU == "" && l.Storage == "" {
		return b
	}
	fill := func(r *manifest.Resources) {
		if l.CPU != "" && r.Limits.CPU == "" {
			r.Limits.CPU = r.Requests.CPU
		}
		if l.Storage != "" && r.Limits.Storage == "" {
			r.Limits.Storage = MemText(DefaultInstanceStorage)
		}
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
		if was < 0 || !same(cur.Workloads[was].Spec, w.Spec) {
			fill(&out.Workloads[i].Spec.Resources)
		}
	}
	for i := range out.CronJobs { // a run is new every time
		fill(&out.CronJobs[i].Spec.Job.Resources)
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
