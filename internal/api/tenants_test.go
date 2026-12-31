package api

import (
	"crypto/tls"
	"crypto/x509"
	"net/http/httptest"
	"strings"
	"testing"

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
	call(admin, "GET", "tenants/red/boxes/web", "", 200)
	call(admin, "GET", "tenants/blue/boxes/web", "", 403)
	call(ci, "PATCH", "tenants/red/boxes/web/limits", "{}", 403)
	call(platform, "GET", "nodes", "", 403)
	call(platform, "GET", "tenants/red/boxes/portal", "", 403)
	call(admin, "POST", "tenants/red/apply", strings.Replace(webManifest, "name: web", "name: second", 1), 400)
	for _, n := range []string{"red", "blue"} {
		st, err := c.m.Tenant(n)
		if err != nil || st.Used.Boxes != 1 || st.Used.Instances != 2 {
			t.Fatal(st, err)
		}
	}
}
