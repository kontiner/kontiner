package master

import (
	"errors"
	"net"
	"slices"
	"testing"

	"github.com/savana-id/kontiner/internal/manifest"
	"github.com/savana-id/kontiner/sdk"
)

func TestTenantHostOwnership(t *testing.T) {
	l := newLab(t, node("a", 8000))
	for _, team := range []string{"red", "blue"} {
		if err := l.m.SetTenantQuota(team, TenantQuota{}); err != nil {
			t.Fatal(err)
		}
	}
	l.succeed(routed("ktn-red--shop", "shop.lab.example", "/"))
	other := mustParse(t, routed("ktn-blue--shop", "Shop.Lab.Example.", "/api"))
	if _, err := l.m.ApplyBox(other, "", "test"); !errors.Is(err, manifest.ErrInvalid) {
		t.Fatal(err)
	}
	same := mustParse(t, routed("ktn-red--other", "shop.lab.example", "/api"))
	if err := l.m.CheckHostnames(same); err != nil {
		t.Fatal(err)
	}
}

func TestPlatformWildcard(t *testing.T) {
	l := newLab(t, node("a", 8000))
	cert, key, err := selfSignedCert([]string{"*.apps.example.com"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = l.m.PutSecret(IngressBox, wildcardRef, "operator", sdk.SecretUpdate{Values: map[string][]byte{TLSCertKey: cert, TLSKeyKey: key}}); err != nil {
		t.Fatal(err)
	}
	pairs, notes := l.m.IngressTLS([]IngressRoute{{Box: "ktn-red--web", Host: "shop.apps.example.com", TLSRef: wildcardRef}, {Box: "ktn-blue--web", Host: "other.example.com", TLSRef: wildcardRef}})
	if len(pairs) != 1 || len(notes) != 1 || pairs[0].Host != "shop.apps.example.com" {
		t.Fatal(len(pairs), notes)
	}
	if _, err := l.m.SecretValues("ktn-red--web", wildcardRef); err == nil {
		t.Fatal("key copied to tenant")
	}
}

func TestRefuseDeletingMountedVolume(t *testing.T) {
	l := newLab(t, node("a", 4000))
	l.succeed(stateful("1", "2Gi"))
	if err := l.m.DeleteVolume("data", "operator", l.now); !errors.Is(err, ErrVolumeBusy) {
		t.Fatal(err)
	}
}

func TestTenantCapacity(t *testing.T) {
	l := newLab(t, node("a", 8000))
	q := TenantQuota{CPUMillis: 1000, MemBytes: 256 << 20, Instances: 2, Boxes: 2}
	if err := l.m.SetTenantQuota("red", q); err != nil {
		t.Fatal(err)
	}
	makeBox := func(name string) *manifest.Bundle {
		b := limitedBundle(t, 1, "700m")
		b.Box = "ktn-red--" + name
		b.Workloads[0].Spec.Resources.Limits.Memory = "128Mi"
		return b
	}
	if _, err := l.m.ApplyBox(makeBox("web"), "", "test"); err != nil {
		t.Fatal(err)
	}
	if _, err := l.m.ApplyBox(makeBox("app"), "", "test"); !errors.Is(err, manifest.ErrInvalid) {
		t.Fatal("over quota", err)
	}
	if _, err := l.m.SetBoxLimits("ktn-red--web", limitChange("2", "128Mi"), "test", l.now); !errors.Is(err, ErrBoxLimit) {
		t.Fatal(err)
	}
	st, err := l.m.Tenant("red")
	if err != nil || st.Used.CPUMillis != 700 || st.Used.MemBytes != 128<<20 {
		t.Fatal(st, err)
	}
}

func TestPlatformAddresses(t *testing.T) {
	l := newLab(t, node("a", 8000))
	got := l.m.SetPlatform([]string{"198.51.100.0/28", "203.0.113.5"}, []Address{
		NewAddress("one", []string{"203.0.113.5", "127.0.0.1", "master.example.com"}, "10.0.0.9:9433", net.ParseIP("203.0.113.6"), ":443"),
		{Name: "two", API: "203.0.113.7:9433", Public: "[2001:db8::1]:9443"},
	})
	want := []string{"198.51.100.0/28", "203.0.113.5/32", "203.0.113.6/32", "203.0.113.7/32"}
	if !slices.Equal(got, want) {
		t.Fatal(got)
	}
	p, err := l.m.NetworkPlan("a")
	if err != nil || !slices.Equal(p.Platform, want) || p.Validate() != nil {
		t.Fatal(p.Platform, err, p.Validate())
	}
}
