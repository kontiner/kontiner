package master

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strings"

	"github.com/savana-id/kontiner/internal/manifest"
	"github.com/savana-id/kontiner/internal/store"
	"github.com/savana-id/kontiner/internal/tenant"
)

// TenantQuota uses absolute limits. Zero leaves a dimension unrestricted.
type TenantQuota struct {
	CPUMillis    int64 `json:"cpuMillis"`
	MemBytes     int64 `json:"memBytes"`
	StorageBytes int64 `json:"storageBytes"`
	Boxes        int64 `json:"boxes"`
	Instances    int64 `json:"instances"`
	Operations   int64 `json:"operations"`
}

type TenantStatus struct {
	Name  string      `json:"name"`
	Quota TenantQuota `json:"quota"`
	Used  TenantQuota `json:"used"`
}

func (q TenantQuota) values() [6]int64 {
	return [6]int64{q.CPUMillis, q.MemBytes, q.StorageBytes, q.Boxes, q.Instances, q.Operations}
}

// SetTenantQuota replaces the quota of a tenant, and makes it if it is missing.
func (m *Master) SetTenantQuota(t string, q TenantQuota) error { return m.putTenant(t, q, false) }

// CreateTenant makes a tenant. One that exists stays as it is, and gives
// store.ErrConflict, also if another master makes it at the same time.
func (m *Master) CreateTenant(t string, q TenantQuota) error { return m.putTenant(t, q, true) }

func (m *Master) putTenant(t string, q TenantQuota, create bool) error {
	if !tenant.Valid(t) || t == tenant.Default {
		return errors.New("invalid or reserved tenant")
	}
	for _, v := range q.values() {
		if v < 0 {
			return errors.New("quota cannot be negative")
		}
	}
	m.limits.Lock()
	defer m.limits.Unlock()
	key := "tenant/" + t
	it, err := m.KV.Get(key)
	if errors.Is(err, store.ErrNotFound) {
		nodes, e := m.Nodes.List()
		if e != nil {
			return e
		}
		for _, node := range nodes {
			for _, v := range node.Volumes {
				if tenant.Owner(v) == t {
					return errors.New("tenant volume prefix already in use")
				}
			}
		}
		// Do not adopt existing resources when enabling the namespace.
		for _, base := range []string{"boxes/", "boxrev/", "boxlimits/", "volumerequest/", volumeSizePrefix, deletedPrefix, "secrets/", "configs/"} {
			items, e := m.KV.List(base + tenant.Prefix(t))
			if e != nil {
				return e
			}
			if len(items) > 0 {
				return errors.New("tenant prefix already in use")
			}
		}
	} else if err != nil {
		return err
	} else if create {
		return fmt.Errorf("tenant %s exists already: %w", t, store.ErrConflict)
	}
	b, _ := json.Marshal(q)
	_, err = m.KV.Put(key, b, it.Revision) // 0: only if there is still none
	return err
}

// CheckTenant validates the namespace without scanning cluster usage.
func (m *Master) CheckTenant(t string) error {
	if !tenant.Valid(t) || t == tenant.Default {
		return store.ErrNotFound
	}
	_, err := m.KV.Get("tenant/" + t)
	return err
}

func (m *Master) Tenant(t string) (TenantStatus, error) {
	m.limits.Lock()
	defer m.limits.Unlock()
	return m.tenantStatus(t, nil, nil)
}

func (m *Master) tenantStatus(t string, next *manifest.Bundle, changed map[string]int64) (TenantStatus, error) {
	st := TenantStatus{Name: t}
	if !tenant.Valid(t) {
		return st, store.ErrNotFound
	}
	it, err := m.KV.Get("tenant/" + t)
	if err != nil {
		return st, err
	}
	if err = json.Unmarshal(it.Value, &st.Quota); err != nil {
		return st, err
	}
	boxes, err := m.boxRecords()
	if err != nil {
		return st, err
	}
	sizes, err := m.volumeSizes()
	if err != nil {
		return st, err
	}
	maps.Copy(sizes, changed)
	u := &st.Used
	// Retained volumes continue to count after their Box disappears.
	for v, n := range sizes {
		if tenant.Owner(v) == t {
			u.StorageBytes += n
		}
	}
	add := func(b *manifest.Bundle) {
		u.Boxes++
		need := boxNeeds(b, nil)
		u.CPUMillis += need.CPUMillis
		u.MemBytes += need.MemBytes
		u.StorageBytes += need.StorageBytes
		u.Instances += int64(len(b.CronJobs))
		for _, w := range b.Workloads {
			n := w.Spec.Replicas
			if sc, ok := b.Autoscale(w); ok {
				n = max(n, sc.MaxReplicas)
			}
			u.Instances += int64(n)
		}
	}
	for _, r := range boxes {
		if tenant.Owner(r.Name) == t && (next == nil || next.Box != r.Name) {
			add(&r.Bundle)
		}
	}
	if next != nil {
		add(next)
	}
	ops, err := m.Operations.List()
	if err != nil {
		return st, err
	}
	for _, op := range ops {
		if !op.Phase.Terminal() && strings.HasPrefix(op.Target, "box/"+tenant.Prefix(t)) {
			u.Operations++
		}
	}
	return st, nil
}

func (m *Master) checkTenant(b *manifest.Bundle, sizes map[string]int64) error {
	t := tenant.Owner(b.Box)
	for _, sv := range b.Services {
		for _, client := range sv.Spec.ShareWith {
			if client == "*" && t == tenant.Default {
				continue
			}
			if client == "*" || tenant.Owner(client) != t {
				return &manifest.Error{Problems: []string{"shareWith must stay within one tenant"}}
			}
		}
	}
	for _, v := range b.Volumes {
		if _, err := m.KV.Get(deletedPrefix + v); err == nil {
			return &manifest.Error{Problems: []string{"volume name retired"}}
		} else if !errors.Is(err, store.ErrNotFound) {
			return err
		}
		if tenant.Owner(v) != t {
			return &manifest.Error{Problems: []string{"volume belongs to another tenant"}}
		}
	}
	if t == tenant.Default {
		return nil
	}
	st, err := m.tenantStatus(t, b, sizes)
	if err != nil {
		return err
	}
	check := func(w manifest.WorkloadSpec) error {
		lim := w.Resources.Limits
		if w.Global() || st.Quota.CPUMillis > 0 && lim.CPU == "" || st.Quota.MemBytes > 0 && lim.Memory == "" || st.Quota.StorageBytes > 0 && lim.Storage == "" {
			return &manifest.Error{Problems: []string{"tenant workloads require fixed placement counts and limits for each capped resource"}}
		}
		return nil
	}
	for _, w := range b.Workloads {
		if err := check(w.Spec); err != nil {
			return err
		}
	}
	for _, j := range b.CronJobs {
		if err := check(j.Spec.Job); err != nil {
			return err
		}
		if j.Spec.Policy() == manifest.ConcurrencyAllow {
			return &manifest.Error{Problems: []string{"tenant jobs cannot overlap"}}
		}
	}
	if st.Quota.StorageBytes > 0 && len(b.Volumes) > 0 {
		stored, e := m.volumeSizes()
		if e != nil {
			return e
		}
		maps.Copy(stored, sizes)
		for _, v := range b.Volumes {
			n := stored[v]
			if n <= 0 {
				return &manifest.Error{Problems: []string{"tenant volumes require a size"}}
			}
		}
	}
	used := st.Used.values()
	for i, v := range st.Quota.values() {
		if used[i] < 0 || v > 0 && used[i] > v {
			old, e := m.tenantStatus(t, nil, nil)
			if e != nil {
				return e
			}
			if used[i] >= 0 && i != 5 && used[i] <= old.Used.values()[i] {
				continue
			}
			return &manifest.Error{Problems: []string{fmt.Sprintf("tenant quota exceeded: %s", []string{"cpu", "memory", "storage", "boxes", "instances", "operations"}[i])}}
		}
	}
	return nil
}
