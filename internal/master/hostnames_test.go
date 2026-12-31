package master

import (
	"errors"
	"strings"
	"testing"

	"github.com/savana-id/kontiner/internal/manifest"
)

func routed(box, host, path string) string {
	return strings.Replace(strings.Replace(shop("1", 1, ""), "metadata: {name: shop}", "metadata: {name: "+box+"}", 1),
		"{kind: Service, name: web}", "{kind: Service, name: web}, {kind: Ingress, name: web}", 1) +
		"---\napiVersion: kontiner.io/v1alpha1\nkind: Ingress\nmetadata: {name: web}\nspec: {host: " + host + ", path: " + path + ", service: web, tlsRef: tls}\n"
}

func TestHostnameHasOneBox(t *testing.T) {
	l := newLab(t, node("a", 8000))
	apply := func(doc string) error {
		_, err := l.m.ApplyBox(mustParse(t, doc), "", "ops/ci")
		l.settle()
		return err
	}
	refused := func(what string, err error) {
		t.Helper()
		if !errors.Is(err, manifest.ErrInvalid) || !strings.Contains(err.Error(), "another Box already has shop.lab.example/") || strings.Contains(err.Error(), "first") {
			t.Errorf("%s: %v", what, err)
		}
	}
	if err := apply(routed("first", "shop.lab.example", "/")); err != nil {
		t.Fatal(err)
	}
	refused("same", apply(routed("other", "shop.lab.example", "/")))
	refused("other spelling", apply(routed("other", "Shop.Lab.Example.", "/")))
	if _, err := l.m.PreviewApply(mustParse(t, routed("other", "shop.lab.example", "/"))); err == nil {
		t.Error("the preview accepts it")
	}
	refused("dry run", l.m.CheckHostnames(mustParse(t, routed("other", "shop.lab.example", "/"))))
	for _, doc := range []string{routed("other", "shop.lab.example", "/api"), routed("other", "blog.lab.example", "/"), routed("first", "shop.lab.example", "/")} {
		if err := apply(doc); err != nil {
			t.Errorf("%v\n%s", err, doc)
		}
	}
	// It is free once its Box gave it up.
	if err := apply(routed("first", "new.lab.example", "/")); err != nil {
		t.Fatal(err)
	}
	if err := apply(routed("other", "shop.lab.example", "/")); err != nil {
		t.Errorf("free again: %v", err)
	}
	// Not by a rollback either.
	_, err := l.m.RollbackBox("first", 1, 0, "", "ops/ci")
	refused("rollback", err)
}

// Boxes that share one since before the check can still be changed.
func TestHostnameSharedBefore(t *testing.T) {
	l := newLab(t, node("a", 8000))
	for _, box := range []string{"first", "other"} {
		if _, err := l.m.ApplyBox(mustParse(t, routed(box, box+".lab.example", "/")), "", "ops/ci"); err != nil {
			t.Fatal(err)
		}
		l.settle()
	}
	rec, rev, err := l.m.getBox("other")
	if err != nil {
		t.Fatal(err)
	}
	rec.Bundle.Ingresses[0].Spec.Host = "first.lab.example"
	if rec.Digest, _, err = digest(&rec.Bundle); err != nil {
		t.Fatal(err)
	}
	rec.Revision++
	if err := l.m.recordRevision(rec, rev); err != nil {
		t.Fatal(err)
	}
	if _, err := l.m.ApplyBox(mustParse(t, strings.Replace(routed("other", "first.lab.example", "/"), "web:1", "web:2", 1)), "", "ops/ci"); err != nil {
		t.Errorf("change: %v", err)
	}
	for _, box := range []string{"first", "other"} {
		if st, err := l.m.GetBoxStatus(box); err != nil || !strings.Contains(strings.Join(st.Warnings, " "), "another Box also has first.lab.example/") {
			t.Errorf("%s: %q %v", box, st.Warnings, err)
		}
	}
}
