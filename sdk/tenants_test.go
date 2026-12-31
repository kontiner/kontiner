package sdk_test

import (
	"io"
	"net/http"
	"testing"

	"github.com/savana-id/kontiner/sdk"
)

func TestTenantSDK(t *testing.T) {
	c, _ := scripted(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "PUT /api/v1/tenants/red/quota", "GET /api/v1/tenants/red/quota":
			io.WriteString(w, `{"name":"red","quota":{"boxes":2}}`)
		case "DELETE /api/v1/tenants/red/volumes/data":
			w.WriteHeader(202)
		default:
			t.Error(r.URL)
		}
	})
	for _, bad := range []string{"default", "../nodes", "a--b", ""} {
		if _, err := c.ForTenant(bad); err == nil {
			t.Fatal(bad)
		}
	}
	red, err := c.ForTenant("red")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = red.SetTenantQuota(t.Context(), sdk.TenantQuota{Boxes: 2}); err != nil {
		t.Fatal(err)
	}
	if st, err := red.TenantUsage(t.Context()); err != nil || st.Quota.Boxes != 2 {
		t.Fatal(st, err)
	}
	if err := red.DeleteVolume(t.Context(), "data"); err != nil {
		t.Fatal(err)
	}
}
