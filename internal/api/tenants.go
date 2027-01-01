package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/savana-id/kontiner/internal/ca"
	"github.com/savana-id/kontiner/internal/manifest"
	"github.com/savana-id/kontiner/internal/master"
	"github.com/savana-id/kontiner/internal/store"
	"github.com/savana-id/kontiner/internal/tenant"
)

func (s *Server) tenantRoutes(mux *router) {
	mux.HandleFunc("DELETE /api/v1/tenants/{tenant}/volumes/{name}", s.requireID(s.inTenant(s.deleteVolume, false), ca.RolePlatform))
	mux.HandleFunc("GET /api/v1/tenants/{tenant}/volumes", s.requireID(s.inTenant(s.tenantVolumes, false), ca.RolePlatform, ca.RoleTenantAdmin, ca.RoleTenantDeployer))
	mux.HandleFunc("GET /api/v1/tenants/{tenant}/instances", s.requireID(s.inTenant(s.tenantInstances, false), ca.RolePlatform, ca.RoleTenantAdmin, ca.RoleTenantDeployer))
	mux.HandleFunc("POST /api/v1/tenants/{tenant}/boxes/{name}/delete", s.requireID(s.inTenant(s.deleteBoxAt, false), ca.RolePlatform, ca.RoleTenantAdmin))
	mux.HandleFunc("GET /api/v1/tenants/{tenant}/boxes/{name}/secrets", s.requireID(s.inTenant(s.listSecrets, false), ca.RolePlatform, ca.RoleTenantAdmin))
	mux.HandleFunc("GET /api/v1/tenants/{tenant}/operations/{id}/result", s.requireID(s.inTenant(s.operationResult, false), ca.RolePlatform, ca.RoleTenantAdmin, ca.RoleTenantDeployer))
	mux.HandleFunc("GET /api/v1/tenants/{tenant}/logs", s.requireID(s.inTenant(s.getLogs, false), ca.RolePlatform, ca.RoleTenantAdmin, ca.RoleTenantDeployer))
	mux.HandleFunc("GET /api/v1/tenants/{tenant}/operations/{id}", s.requireID(s.inTenant(s.getOperation, false), ca.RolePlatform, ca.RoleTenantAdmin, ca.RoleTenantDeployer))
	mux.HandleFunc("PUT /api/v1/tenants/{tenant}/quota", s.requireID(s.inTenant(s.setQuota, true), ca.RoleOperator, ca.RolePlatform))
	mux.HandleFunc("POST /api/v1/tenants/{tenant}/quota", s.requireID(s.inTenant(s.createTenant, true), ca.RoleOperator, ca.RolePlatform))
	mux.HandleFunc("GET /api/v1/tenants/{tenant}/quota", s.requireID(s.inTenant(s.getQuota, false), ca.RoleOperator, ca.RolePlatform, ca.RoleTenantAdmin, ca.RoleTenantDeployer))
	mux.HandleFunc("POST /api/v1/tenants/{tenant}/apply", s.requireID(s.inTenant(s.apply, false), ca.RolePlatform, ca.RoleTenantAdmin, ca.RoleTenantDeployer))
	mux.HandleFunc("GET /api/v1/tenants/{tenant}/boxes", s.requireID(s.inTenant(s.listBoxes, false), ca.RolePlatform, ca.RoleTenantAdmin, ca.RoleTenantDeployer))
	mux.HandleFunc("GET /api/v1/tenants/{tenant}/boxes/{name}", s.requireID(s.inTenant(s.getBox, false), ca.RolePlatform, ca.RoleTenantAdmin, ca.RoleTenantDeployer))
	mux.HandleFunc("DELETE /api/v1/tenants/{tenant}/boxes/{name}", s.requireID(s.inTenant(s.deleteBox, false), ca.RolePlatform, ca.RoleTenantAdmin))
	mux.HandleFunc("POST /api/v1/tenants/{tenant}/boxes/{name}/rollback", s.requireID(s.inTenant(s.rollback, false), ca.RolePlatform, ca.RoleTenantAdmin, ca.RoleTenantDeployer))
	mux.HandleFunc("GET /api/v1/tenants/{tenant}/boxes/{name}/limits", s.requireID(s.inTenant(s.getBoxLimits, false), ca.RolePlatform, ca.RoleTenantAdmin, ca.RoleTenantDeployer))
	mux.HandleFunc("PATCH /api/v1/tenants/{tenant}/boxes/{name}/limits", s.requireID(s.inTenant(s.setBoxLimits, false), ca.RolePlatform, ca.RoleTenantAdmin))
	mux.HandleFunc("PUT /api/v1/tenants/{tenant}/boxes/{name}/secrets/{secret}", s.requireID(s.inTenant(s.putSecret, false), ca.RolePlatform, ca.RoleTenantAdmin))
	mux.HandleFunc("DELETE /api/v1/tenants/{tenant}/boxes/{name}/secrets/{secret}", s.requireID(s.inTenant(s.deleteSecret, false), ca.RolePlatform, ca.RoleTenantAdmin))
	mux.HandleFunc("PUT /api/v1/tenants/{tenant}/boxes/{name}/configs/{config}", s.requireID(s.inTenant(s.putConfig, false), ca.RolePlatform, ca.RoleTenantAdmin))
	mux.HandleFunc("DELETE /api/v1/tenants/{tenant}/boxes/{name}/configs/{config}", s.requireID(s.inTenant(s.deleteConfig, false), ca.RolePlatform, ca.RoleTenantAdmin))
}

func (s *Server) inTenant(h func(http.ResponseWriter, *http.Request, Identity), create bool) func(http.ResponseWriter, *http.Request, Identity) {
	return func(w http.ResponseWriter, r *http.Request, id Identity) {
		t := r.PathValue("tenant")
		if !tenant.Valid(t) || t == tenant.Default || id.Tenant != "" && id.Tenant != t {
			writeErr(w, 403, CodeForbidden, "tenant denied")
			return
		}
		if !create {
			if err := s.M.CheckTenant(t); err != nil {
				fromError(w, err)
				return
			}
		}
		id.Tenant = t
		w = tenantWriter{w, tenant.Prefix(t)}
		if q := r.URL.Query(); q.Get("box") != "" {
			name, err := tenant.Name(t, q.Get("box"))
			if err != nil {
				writeErr(w, 400, CodeInvalid, err.Error())
				return
			}
			q.Set("box", name)
			r.URL.RawQuery = q.Encode()
		}
		// The ID of an instance begins with the name of its Box.
		if q := r.URL.Query(); q.Get("instance") != "" {
			q.Set("instance", tenant.Prefix(t)+q.Get("instance"))
			r.URL.RawQuery = q.Encode()
		}
		if n := r.PathValue("name"); n != "" {
			name, err := tenant.Name(t, n)
			if err != nil || master.SystemBox(n) {
				writeErr(w, 403, CodeForbidden, "Box denied")
				return
			}
			r.SetPathValue("name", name)
		}
		h(w, r, id)
	}
}

// tenantWriter carries the answer of a tenant route. writeJSON takes the
// prefix of the tenant out of it, so a caller sees the names it gave itself,
// and no handler can forget one.
type tenantWriter struct {
	http.ResponseWriter
	prefix string
}

func (w tenantWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// ownText are the fields that hold the application's own text: the master
// never writes a name there, so it stays as it is.
var ownText = map[string]bool{"line": true, "env": true, "configEnv": true, "files": true,
	"configFiles": true, "command": true, "args": true, "labels": true}

// logical returns v with logical names, in messages too.
func (w tenantWriter) logical(v any) any {
	raw, err := json.Marshal(v)
	if err != nil || !bytes.Contains(raw, []byte(w.prefix)) {
		return v
	}
	var x any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if dec.Decode(&x) != nil {
		return v
	}
	var walk func(any) any
	walk = func(x any) any {
		switch x := x.(type) {
		case string:
			return strings.ReplaceAll(x, w.prefix, "")
		case []any:
			for i := range x {
				x[i] = walk(x[i])
			}
		case map[string]any:
			out := make(map[string]any, len(x))
			for k, e := range x {
				if !ownText[k] {
					e = walk(e)
				}
				out[strings.ReplaceAll(k, w.prefix, "")] = e
			}
			return out
		}
		return x
	}
	return walk(x)
}

func (s *Server) setQuota(w http.ResponseWriter, r *http.Request, id Identity) {
	s.putQuota(w, r, id, s.M.SetTenantQuota)
}

// createTenant has a route of its own instead of a condition in a header: a
// master that is too old would ignore that, and replace the quota.
func (s *Server) createTenant(w http.ResponseWriter, r *http.Request, id Identity) {
	s.putQuota(w, r, id, s.M.CreateTenant)
}

func (s *Server) putQuota(w http.ResponseWriter, r *http.Request, id Identity, put func(string, master.TenantQuota) error) {
	var q master.TenantQuota
	if !decode(w, r, &q) {
		return
	}
	if err := put(id.Tenant, q); errors.Is(err, store.ErrConflict) {
		fromError(w, err)
		return
	} else if err != nil {
		writeErr(w, 400, CodeInvalid, err.Error())
		return
	}
	s.getQuota(w, r, id)
}

func (s *Server) getQuota(w http.ResponseWriter, r *http.Request, id Identity) {
	st, err := s.M.Tenant(id.Tenant)
	if err != nil {
		fromError(w, err)
		return
	}
	writeJSON(w, 200, st)
}

func scopeManifest(t string, b *manifest.Bundle) error {
	if master.SystemBox(b.Box) || b.APIAccess != nil || len(b.Objects)+len(b.ExternalSecrets)+len(b.ExternalConfigs) > 0 {
		return errors.New("system resources not allowed in tenant manifests")
	}
	qualify := func(n *string) error {
		v, e := tenant.Name(t, *n)
		if e == nil {
			*n = v
		}
		return e
	}
	if err := qualify(&b.Box); err != nil {
		return err
	}
	for i, m := range b.Members {
		if m.Kind == "Volume" {
			if m.Standby != "" {
				return errors.New("tenant may not select a standby node")
			}
			if err := qualify(&b.Members[i].Name); err != nil {
				return err
			}
		}
	}
	for i := range b.Volumes {
		if err := qualify(&b.Volumes[i]); err != nil {
			return err
		}
	}
	mounts := func(w manifest.WorkloadSpec) error {
		if len(w.NodeSelector)+len(w.NodePreference) > 0 {
			return errors.New("tenant may not select nodes")
		}
		for i := range w.Volumes {
			if err := qualify(&w.Volumes[i].Name); err != nil {
				return err
			}
		}
		return nil
	}
	for _, w := range b.Workloads {
		if err := mounts(w.Spec); err != nil {
			return err
		}
	}
	for _, j := range b.CronJobs {
		if err := mounts(j.Spec.Job); err != nil {
			return err
		}
	}
	for _, s := range b.Services {
		// A port of every worker is shared by all tenants, and goes around
		// the ingress controller.
		if s.Spec.Type != "" {
			return fmt.Errorf("Service %q: type %s is not allowed for a tenant: use an Ingress", s.Name, s.Spec.Type)
		}
		for i := range s.Spec.ShareWith {
			if err := qualify(&s.Spec.ShareWith[i]); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Server) tenantVolumes(w http.ResponseWriter, r *http.Request, id Identity) {
	all, err := s.M.ListVolumes()
	if err != nil {
		fromError(w, err)
		return
	}
	items := []master.VolumeSummary{}
	for _, v := range all {
		if tenant.Owner(v.Name) != id.Tenant || v.Box != "" && !id.MayUseBox(v.Box) {
			continue
		}
		items = append(items, v)
	}
	writeJSON(w, 200, ItemList[master.VolumeSummary]{Items: items})
}

func (s *Server) tenantInstances(w http.ResponseWriter, r *http.Request, id Identity) {
	all, err := s.M.ListInstances()
	if err != nil {
		fromError(w, err)
		return
	}
	items := []master.InstanceSummary{}
	for _, v := range all {
		if id.MayUseBox(v.Box) {
			items = append(items, v)
		}
	}
	writeJSON(w, 200, ItemList[master.InstanceSummary]{Items: items})
}
