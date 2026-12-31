package master

import (
	"errors"
	"fmt"
	"github.com/savana-id/kontiner/internal/tenant"
	"maps"
	"slices"
	"strings"

	"github.com/savana-id/kontiner/internal/ingress"
	"github.com/savana-id/kontiner/internal/manifest"
	"github.com/savana-id/kontiner/internal/store"
)

// claims are the hostnames with their paths that the Ingresses of b route, by
// the name of the Ingress.
func claims(b *manifest.Bundle) map[string]string {
	out := map[string]string{}
	for _, in := range b.Ingresses {
		out[ingress.Host(in.Spec.Host)+in.Spec.Path] = in.Name
	}
	return out
}

// claimedTwice returns which of the claims another Box has too. It does not say
// which Box: a deployer may be limited to its own.
func (m *Master) claimedTwice(box string, of map[string]string) ([]string, error) {
	if len(of) == 0 {
		return nil, nil
	}
	boxes, err := m.boxRecords()
	if err != nil {
		return nil, err
	}
	twice := map[string]bool{}
	for _, rec := range boxes {
		if rec.Name == box {
			continue
		}
		for c := range claims(&rec.Bundle) {
			if tenant.Owner(box) != tenant.Owner(rec.Name) {
				host, _, _ := strings.Cut(c, "/")
				for candidate := range of {
					h, _, _ := strings.Cut(candidate, "/")
					if h == host {
						twice[candidate] = true
					}
				}
			}
			if _, ok := of[c]; ok {
				twice[c] = true
			}
		}
	}
	return slices.Sorted(maps.Keys(twice)), nil
}

// checkHostnames refuses an Ingress that takes a hostname and path that another
// Box has: requests would go to either. One that the Box had before is left
// alone, so that a Box from an older master can still be repaired and changed.
func (m *Master) checkHostnames(old, b *manifest.Bundle) error {
	now := claims(b)
	for c := range claims(old) {
		delete(now, c)
	}
	twice, err := m.claimedTwice(b.Box, now)
	if err != nil || len(twice) == 0 {
		return err
	}
	var problems []string
	for _, c := range twice {
		problems = append(problems, fmt.Sprintf("Ingress %q: another Box already has %s (kt get ingresses)", now[c], c))
	}
	return &manifest.Error{Problems: problems}
}

// CheckHostnames is checkHostnames against the recorded Box, for a dry run.
func (m *Master) CheckHostnames(b *manifest.Bundle) error {
	rec, _, err := m.getBox(b.Box)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return err
	}
	return m.checkHostnames(&rec.Bundle, b)
}

// hostnameWarnings names the claims of a Box that another one has too.
func (m *Master) hostnameWarnings(b *manifest.Bundle) ([]string, error) {
	of := claims(b)
	twice, err := m.claimedTwice(b.Box, of)
	var out []string
	for _, c := range twice {
		out = append(out, fmt.Sprintf("ingress %s: another Box also has %s, so requests can go to either: change one of them", of[c], c))
	}
	return out, err
}
