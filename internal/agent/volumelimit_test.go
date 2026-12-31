package agent

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"testing"

	"github.com/savana-id/kontiner/internal/volume"
)

type fakeQuotas struct{ calls []string }

func (f *fakeQuotas) Limit(_ context.Context, path string, bytes int64) error {
	f.calls = append(f.calls, fmt.Sprintf("limit %s %d", filepath.Base(filepath.Dir(path)), bytes))
	return nil
}

func (f *fakeQuotas) Count(_ context.Context, path string) error {
	f.calls = append(f.calls, "count "+filepath.Base(filepath.Dir(path)))
	return nil
}

func TestVolumeLimits(t *testing.T) {
	st := volume.NewStore(t.TempDir(), volume.DirSubvolumer{})
	for _, name := range []string{"a", "b"} {
		if _, err := st.Create(t.Context(), name, "n"); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		name  string
		sizes map[string]int64
		count bool
		want  []string
	}{
		{"nothing to do", nil, false, nil},
		{"one size", map[string]int64{"b": 5, "elsewhere": 7}, false, []string{"limit b 5"}},
		// A removed limit does not keep the volume from being measured.
		{"measure", map[string]int64{"a": 0}, true, []string{"count a", "limit a 0", "count b"}},
	} {
		q := &fakeQuotas{}
		l := &LocalVolumes{Store: st, Quotas: q}
		if errs := l.Limit(t.Context(), c.sizes, c.count); len(errs) != 0 || !slices.Equal(q.calls, c.want) {
			t.Errorf("%s: %q %v, want %q", c.name, q.calls, errs, c.want)
		}
	}
}
