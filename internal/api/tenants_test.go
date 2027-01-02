package api

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/savana-id/kontiner/internal/ca"
)

func TestTenantBoundaries(t *testing.T) {
	c := newRouteCaller(t)
	platform := c.cert(ca.RolePlatform)
	admin := c.cert(ca.RoleTenantAdmin, "red")
	ci := c.cert(ca.RoleTenantDeployer, "red")
	call := func(cert *x509.Certificate, method, path, body string, want int) {
		t.Helper()
		r := httptest.NewRequest(method, "/api/v1/"+path, strings.NewReader(body))
		r.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{cert, c.m.CA.Cert}}}
		w := httptest.NewRecorder()
		c.h.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("%s %s: %d %s", method, path, w.Code, w.Body.String())
		}
	}
	for _, team := range []string{"red", "blue"} {
		base := "tenants/" + team + "/"
		call(platform, "PUT", base+"quota", `{"boxes":1,"instances":2}`, 200)
		call(platform, "POST", base+"apply", webManifest, 202)
		call(platform, "GET", base+"boxes/web", "", 200)
	}
	// To make one that exists changes nothing.
	call(platform, "POST", "tenants/red/quota", `{"boxes":9}`, 409)
	call(platform, "POST", "tenants/green/quota", `{"boxes":4}`, 200)
	call(platform, "POST", "tenants/yellow/quota", `{"boxes":-1}`, 400)
	call(admin, "POST", "tenants/red/quota", `{}`, 403)
	for name, boxes := range map[string]int64{"red": 1, "green": 4} {
		if st, err := c.m.Tenant(name); err != nil || st.Quota.Boxes != boxes {
			t.Errorf("%s: %+v, %v", name, st, err)
		}
	}
	call(admin, "GET", "tenants/red/boxes/web", "", 200)
	call(admin, "GET", "tenants/blue/boxes/web", "", 403)
	call(ci, "PATCH", "tenants/red/boxes/web/limits", "{}", 403)
	call(platform, "GET", "nodes", "", 403)
	call(platform, "GET", "tenants/red/boxes/portal", "", 403)
	call(admin, "GET", "tenants/red/boxes/ktn-red--web", "", 403)
	call(admin, "GET", "tenants/red/logs?box=ktn-red--web", "", 400)
	call(admin, "POST", "tenants/red/apply", strings.Replace(webManifest, "name: web", "name: second", 1), 400)
	for _, n := range []string{"red", "blue"} {
		st, err := c.m.Tenant(n)
		if err != nil || st.Used.Boxes != 1 || st.Used.Instances != 2 {
			t.Fatal(st, err)
		}
	}
}

const tenantManifest = `apiVersion: kontiner.io/v1alpha1
kind: Box
metadata: {name: web}
spec:
  members:
    - {kind: Workload, name: web}
    - {kind: Service, name: web}
    - {kind: Volume, name: data, size: 1Gi}
---
apiVersion: kontiner.io/v1alpha1
kind: Workload
metadata: {name: web}
spec:
  image: registry.lab.example/web:1
  replicas: 1
  env: [{name: NOTE, value: ktn-red--mine}]
  resources: {requests: {cpu: 100m, memory: 64Mi}}
  volumes: [{name: data, mountPath: /data}]
  scaling: {mode: manual}
---
apiVersion: kontiner.io/v1alpha1
kind: Service
metadata: {name: web}
spec: {workload: web, protocol: tcp, port: 80, targetPort: 8080, shareWith: [api]}
`

// A tenant sees the names it gave, everywhere, and cannot use the internal ones.
func TestTenantNames(t *testing.T) {
	c := newRouteCaller(t)
	platform := c.cert(ca.RolePlatform)
	call := func(method, path, body string, want int) string {
		t.Helper()
		r := httptest.NewRequest(method, "/api/v1/tenants/red/"+path, strings.NewReader(body))
		r.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{platform, c.m.CA.Cert}}}
		w := httptest.NewRecorder()
		c.h.ServeHTTP(w, r)
		got := w.Body.String()
		if w.Code != want {
			t.Fatalf("%s %s: %d %s", method, path, w.Code, got)
		}
		if !json.Valid(w.Body.Bytes()) && got != "" {
			t.Errorf("%s %s: not JSON: %s", method, path, got)
		}
		if rest := strings.ReplaceAll(got, "ktn-red--mine", ""); strings.Contains(rest, "ktn-red--") {
			t.Errorf("%s %s shows an internal name: %s", method, path, rest)
		}
		return got
	}
	call("PUT", "quota", `{}`, 200)
	if got := call("POST", "apply?dryRun=true&preview=true", tenantManifest, 200); !strings.Contains(got, `"data"`) {
		t.Error(got)
	}
	var res struct{ OperationID, Box string }
	if err := json.Unmarshal([]byte(call("POST", "apply", tenantManifest, 202)), &res); err != nil || res.Box != "web" {
		t.Fatal(res, err)
	}
	if err := c.m.Reconcile(time.Now()); err != nil {
		t.Fatal(err)
	}
	box := call("GET", "boxes/web", "", 200)
	for _, want := range []string{`"name":"data"`, `"shareWith":["api"]`, `"value":"ktn-red--mine"`} {
		if !strings.Contains(box, want) {
			t.Errorf("no %s in %s", want, box)
		}
	}
	if op := call("GET", "operations/"+res.OperationID, "", 200); !strings.Contains(op, `"target":"box/web"`) {
		t.Error(op)
	}
	call("GET", "operations/"+res.OperationID+"/result", "", 200)
	call("GET", "boxes", "", 200)
	call("GET", "boxes/web/limits", "", 200)
	call("GET", "volumes", "", 200)
	call("GET", "instances", "", 200)
	call("POST", "boxes/web/delete", `{"ifRevision":99}`, 412)
	call("GET", "boxes/none", "", 404)
	call("GET", "logs?box=other", "", 404)

	for what, m := range map[string]string{
		"volume":    strings.ReplaceAll(tenantManifest, "name: data", "name: ktn-red--data"),
		"shareWith": strings.Replace(tenantManifest, "[api]", "[ktn-red--api]", 1),
		"NodePort":  strings.Replace(tenantManifest, "shareWith: [api]", "type: NodePort, nodePort: 30025", 1),
		"HostPort":  strings.Replace(tenantManifest, "shareWith: [api]", "type: HostPort, hostPort: 8025", 1),
	} {
		t.Log(what, call("POST", "apply", m, 400))
	}
}

// The ID of an instance in an answer is the one that a request takes.
func TestTenantWriter(t *testing.T) {
	w := tenantWriter{httptest.NewRecorder(), "ktn-red--"}
	writeJSON(w, 200, LogsResponse{Instances: []string{"ktn-red--web-web-1a2b"},
		Items: []LogLine{{Instance: "ktn-red--web-web-1a2b", Line: "ktn-red--web says <hi>"}}})
	got := w.ResponseWriter.(*httptest.ResponseRecorder).Body.String()
	var res LogsResponse
	if err := json.Unmarshal([]byte(got), &res); err != nil {
		t.Fatal(err)
	}
	if res.Instances[0] != "web-web-1a2b" || res.Items[0].Instance != "web-web-1a2b" || res.Items[0].Line != "ktn-red--web says <hi>" {
		t.Error(got)
	}
	s := &Server{}
	var seen string
	h := s.inTenant(func(_ http.ResponseWriter, r *http.Request, _ Identity) { seen = r.URL.Query().Get("instance") }, true)
	r := httptest.NewRequest("GET", "/?instance=web-web-1a2b", nil)
	r.SetPathValue("tenant", "red")
	h(httptest.NewRecorder(), r, Identity{Tenant: "red"})
	if seen != "ktn-red--web-web-1a2b" {
		t.Error(seen)
	}
}

// Who may use only some Boxes cannot join a group: its other Boxes do not agree to it.
func TestNetworkGroupOfAScopedDeployer(t *testing.T) {
	c := newRouteCaller(t)
	all, ci := c.cert(ca.RoleDeployer), c.cert(ca.RoleDeployer, "web", "new")
	apply := func(cert *x509.Certificate, query, doc string, want int) {
		t.Helper()
		r := httptest.NewRequest("POST", "/api/v1/apply"+query, strings.NewReader(doc))
		r.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{cert, c.m.CA.Cert}}}
		w := httptest.NewRecorder()
		c.h.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("%d %s, want %d", w.Code, w.Body.String(), want)
		}
	}
	in := func(group string) string {
		return strings.Replace(webManifest, "spec: {members", "spec: {networkGroup: "+group+", members", 1)
	}
	apply(ci, "?dryRun=true", in("shop"), 403)
	apply(ci, "", in("shop"), 403)
	apply(all, "", in("shop"), 202)
	apply(ci, "?dryRun=true", in("shop"), 200)
	apply(ci, "?dryRun=true", in("other"), 403)
	apply(ci, "?dryRun=true", webManifest, 200)
}
