package image

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
)

func TestTenantAddresses(t *testing.T) {
	platform := netip.MustParseAddr("198.51.100.7")
	rules := TenantRules{Platform: func(a netip.Addr) bool { return a == platform }}
	for address, ok := range map[string]bool{
		"8.8.8.8:443": true, "8.8.8.8:5000": true, "[2606:4700::1111]:443": true, "[::ffff:8.8.8.8]:443": true,
		"198.51.100.7:443": true, "198.51.100.7:5000": false, "[::ffff:198.51.100.7]:5000": false, // port 443 is open to tenants too
		"127.0.0.1:443": false, "10.0.0.5:443": false, "172.16.0.1:443": false, "192.168.1.1:443": false, "0.0.0.0:443": false, "0.1.2.3:443": false,
		"169.254.169.254:443": false, "100.64.0.1:443": false, "198.18.0.1:443": false, "224.0.0.1:443": false, "240.0.0.1:443": false, "255.255.255.255:443": false,
		"[::1]:443": false, "[::]:443": false, "[fe80::1%eth0]:443": false, "[fd00::1]:443": false, "[ff02::1]:443": false,
		"[::ffff:10.0.0.5]:443": false, "[64:ff9b::a00:5]:443": false, "[2002:a00:5::]:443": false, "nonsense": false,
	} {
		if err := rules.check(address); (err == nil) != ok {
			t.Errorf("%s: %v", address, err)
		}
	}
}

func TestOpenHosts(t *testing.T) {
	rules := TenantRules{Hosts: func() ([]string, error) { return []string{"Harbor.lab", "registry.lab:5000", "[fd00::5]"}, nil }}
	for address, want := range map[string]bool{
		"harbor.lab:443": true, "registry.lab:5000": true, "[fd00::5]:443": true,
		"harbor.lab:5432": false, "registry.lab:443": false, "x.harbor.lab:443": false, "10.0.0.5:443": false,
	} {
		if open, err := rules.open(address); err != nil || open != want {
			t.Errorf("%s: %v, %v", address, open, err)
		}
	}
}

func TestTenantPullsStayOutOfPrivateNetworks(t *testing.T) {
	var asked atomic.Int32
	r := newTestRegistry(t, func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) { asked.Add(1); h.ServeHTTP(w, req) })
	})
	r.push("app:1", r.image("linux", "amd64", layerTar(t, ent{name: "f", body: "x"})))
	base := r.srv.Client().Transport.(*http.Transport)
	var open []string
	var failed error
	reg := Registry{Transport: base, TenantTransport: TenantRules{Hosts: func() ([]string, error) { return open, failed }}.Transport(base)}
	red := ForTenantBox(t.Context(), "ktn-red--web")

	// This leaves an open connection, which the tenant must not get.
	if _, err := reg.Resolve(t.Context(), r.ref("app:1"), amd64); err != nil {
		t.Fatalf("a Box without a tenant: %v", err)
	}
	asked.Store(0)
	refused := func(what, host string) {
		t.Helper()
		ref, err := ParseReference(host + "/app:1")
		if err != nil {
			t.Fatal(err)
		}
		_, err = reg.Resolve(red, ref, amd64)
		if err == nil || !strings.Contains(err.Error(), "only if an operator allows it") || asked.Load() != 0 {
			t.Errorf("%s: %v, %d requests", what, err, asked.Load())
		}
		if host != r.host && err != nil && strings.Contains(err.Error(), "127.0.0.1") {
			t.Errorf("%s: shows where the name leads: %v", what, err)
		}
	}
	refused("an address", r.host)
	refused("a name", strings.Replace(r.host, "127.0.0.1", "localhost", 1))
	failed = errors.New("cannot read")
	if _, err := reg.Resolve(red, r.ref("app:1"), amd64); err == nil || asked.Load() != 0 {
		t.Errorf("without the list: %v", err)
	}
	failed, open = nil, []string{r.host}
	if _, err := reg.Resolve(red, r.ref("app:1"), amd64); err != nil {
		t.Errorf("after an operator allowed it: %v", err)
	}
	reg.TenantTransport, open = nil, nil
	asked.Store(0)
	if _, err := reg.Resolve(red, r.ref("app:1"), amd64); err == nil || asked.Load() != 0 {
		t.Errorf("without rules: %v", err)
	}
}

// A registry that a tenant controls can send the node elsewhere.
func TestTenantPullsFollowNoRedirectToPrivateNetworks(t *testing.T) {
	var asked atomic.Int32
	inside := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { asked.Add(1) }))
	defer inside.Close()
	r := newTestRegistry(t, func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			switch {
			case strings.HasPrefix(req.URL.Path, "/v2/moved/manifests/"):
				http.Redirect(w, req, inside.URL+"/", http.StatusTemporaryRedirect)
			case strings.HasPrefix(req.URL.Path, "/v2/login/"):
				w.Header().Set("WWW-Authenticate", `Bearer realm="`+inside.URL+`/token",service="x"`)
				w.WriteHeader(http.StatusUnauthorized)
			default:
				h.ServeHTTP(w, req)
			}
		})
	})
	base := r.srv.Client().Transport.(*http.Transport)
	reg := Registry{TenantTransport: TenantRules{Hosts: func() ([]string, error) { return []string{r.host}, nil }}.Transport(base)}
	for _, name := range []string{"moved:1", "login:1"} {
		_, err := reg.Resolve(ForTenantBox(t.Context(), "ktn-red--web"), r.ref(name), amd64)
		if err == nil || asked.Load() != 0 {
			t.Errorf("%s: %v, %d requests", name, err, asked.Load())
		}
	}
}
