package client

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestRememberMasters(t *testing.T) {
	config := filepath.Join(t.TempDir(), "k", "config.json")
	a, b := "https://a:9433", "https://b:9433"
	rememberMasters(config, a, []string{b})
	rememberMasters(config, b, []string{a})
	if got := knownMasters(config, a); !slices.Equal(got, []string{b}) {
		t.Errorf("a: %v", got)
	}
	rememberMasters(config, a, nil)
	if knownMasters(config, a) != nil || knownMasters(config, b) == nil {
		t.Errorf("%v", readMasters(config))
	}
	if fi, err := os.Stat(mastersPath(config)); err != nil || fi.Mode().Perm() != 0o600 {
		t.Errorf("%v %v", fi, err)
	}
	if err := os.WriteFile(mastersPath(config), []byte("broken"), 0o600); err != nil {
		t.Fatal(err)
	}
	if knownMasters(config, b) != nil {
		t.Error("a broken cache counts")
	}
}
