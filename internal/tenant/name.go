// Package tenant maps logical Box and volume names onto DNS labels.
package tenant

import (
	"fmt"
	"regexp"
	"strings"
)

const Default = "default"

var label = regexp.MustCompile("^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$")

func Valid(t string) bool { return label.MatchString(t) && !strings.Contains(t, "--") && len(t) <= 32 }
func Prefix(t string) string {
	if t == Default {
		return ""
	}
	return "ktn-" + t + "--"
}

func Split(s string) (string, string) {
	if rest, ok := strings.CutPrefix(s, "ktn-"); ok {
		if t, n, ok := strings.Cut(rest, "--"); ok && Valid(t) && t != Default && label.MatchString(n) {
			return t, n
		}
	}
	return Default, s
}

func Owner(s string) string { t, _ := Split(s); return t }
func Name(t, n string) (string, error) {
	s := Prefix(t) + n
	if !Valid(t) || !label.MatchString(n) || !label.MatchString(s) || Owner(s) != t {
		return "", fmt.Errorf("invalid tenant or resource name, or qualified name exceeds 63 characters")
	}
	return s, nil
}
