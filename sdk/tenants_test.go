package sdk_test

import (
	"errors"
	"io"
	"net/http"
	"strings"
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

func TestCreateTenant(t *testing.T) {
	status, body := 200, `{"name":"red","quota":{"boxes":2}}`
	c, _ := scripted(t, func(w http.ResponseWriter, r *http.Request) {
		if sent, _ := io.ReadAll(r.Body); r.Method+" "+r.URL.Path != "POST /api/v1/tenants/red/quota" || !strings.Contains(string(sent), `"boxes":2`) {
			t.Errorf("%s %s: %s", r.Method, r.URL, sent)
		}
		w.WriteHeader(status)
		io.WriteString(w, body)
	})
	if _, err := c.CreateTenant(t.Context(), sdk.TenantQuota{}); !errors.Is(err, sdk.ErrInvalid) {
		t.Errorf("without a tenant: %v", err)
	}
	red, err := c.ForTenant("red")
	if err != nil {
		t.Fatal(err)
	}
	if st, err := red.CreateTenant(t.Context(), sdk.TenantQuota{Boxes: 2}); err != nil || st.Quota.Boxes != 2 {
		t.Errorf("%+v, %v", st, err)
	}
	status, body = 409, `{"error":{"code":"conflict","message":"tenant red exists already"}}`
	if _, err := red.CreateTenant(t.Context(), sdk.TenantQuota{Boxes: 2}); !errors.Is(err, sdk.ErrConflict) {
		t.Errorf("it exists: %v", err)
	}
	status, body = 405, "Method Not Allowed" // a master without this route
	if _, err := red.CreateTenant(t.Context(), sdk.TenantQuota{Boxes: 2}); !errors.Is(err, sdk.ErrIncompatible) {
		t.Errorf("a master that is too old: %v", err)
	}
}
