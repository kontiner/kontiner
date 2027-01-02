package volume

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
)

func TestQuotas(t *testing.T) {
	sys := t.TempDir()
	group := filepath.Join(sys, "fs", "qgroups", "0_257")
	var ran []string
	q := &Quotas{Dir: sys, Subvolume: func(string) (string, uint64, error) { return "fs", 257, nil }}
	q.Run = func(_ context.Context, args ...string) error {
		ran = append(ran, strings.Join(args, " "))
		if args[0] == "quota" {
			return os.MkdirAll(filepath.Join(sys, "fs", "qgroups"), 0o755)
		}
		return nil
	}
	steps := func(when string, limit int64, want ...string) {
		t.Helper()
		ran = nil
		if err := q.Limit(t.Context(), "/v", limit); err != nil || !slices.Equal(ran, want) {
			t.Errorf("%s: ran %q %v, want %q", when, ran, err, want)
		}
	}
	steps("no limit, quotas off", 0)
	steps("first limit", 1<<30, "quota enable /v", "qgroup limit 1073741824 /v")
	kernel := func(flags, limit string) {
		t.Helper()
		if err := errors.Join(os.MkdirAll(group, 0o755), os.WriteFile(filepath.Join(group, "limit_flags"), []byte(flags+"\n"), 0o600),
			os.WriteFile(filepath.Join(group, "max_referenced"), []byte(limit+"\n"), 0o600)); err != nil {
			t.Fatal(err)
		}
	}
	kernel("0x1", "1073741824")
	if err := os.WriteFile(filepath.Join(group, "referenced"), []byte("4096\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if used, limit, err := q.Measure("/v"); used != 4096 || limit != 1<<30 || err != nil {
		t.Errorf("measured %d of %d, %v", used, limit, err)
	}
	steps("the same", 1<<30)
	steps("grown", 2<<30, "qgroup limit 2147483648 /v")
	steps("removed", 0, "qgroup limit none /v")
	kernel("0x0", "0")
	if _, _, err := q.Measure("/v"); !errors.Is(err, ErrNoUsage) {
		t.Errorf("measured without a limit: %v", err)
	}
	steps("still none", 0)
	steps("limited again", 1<<30, "qgroup limit 1073741824 /v")

	q.Subvolume = func(string) (string, uint64, error) { return "", 0, ErrNoUsage }
	if err := q.Limit(t.Context(), "/v", 1); err == nil {
		t.Error("a plain directory was limited")
	}
	if done, err := q.Destroy(t.Context(), "/v"); done || err != nil {
		t.Errorf("a plain directory: %v %v", done, err)
	}
}

// TestBtrfsQuotasSmoke limits a volume with the real kernel, on a Btrfs of its
// own whose quotas are off: run as root with KONTINER_LIMIT_DIR.
func TestBtrfsQuotasSmoke(t *testing.T) {
	base := os.Getenv("KONTINER_LIMIT_DIR")
	if base == "" || os.Geteuid() != 0 {
		t.Skip("set KONTINER_LIMIT_DIR to a new Btrfs and run as root")
	}
	ctx, q := t.Context(), &Quotas{Log: os.Stderr}
	path := filepath.Join(base, "limited")
	if err := q.Create(ctx, path); err != nil {
		t.Fatal(err)
	}
	fill := func(mib int) error {
		f, err := os.Create(filepath.Join(path, "file"))
		if err != nil {
			return err
		}
		defer f.Close()
		b := make([]byte, 1<<20)
		for i := range b {
			b[i] = byte(i * 7)
		}
		for range mib {
			if _, err := f.Write(b); err != nil {
				return err
			}
		}
		return f.Sync()
	}
	if err := fill(10); err != nil {
		t.Fatal(err)
	}
	if err := q.Limit(ctx, path, 32<<20); err != nil {
		t.Fatal(err)
	}
	if err := fill(64); !errors.Is(err, syscall.EDQUOT) {
		t.Errorf("over the limit: %v", err)
	}
	if err := q.Limit(ctx, path, 128<<20); err != nil {
		t.Fatal(err)
	}
	if err := fill(64); err != nil {
		t.Errorf("after it grew: %v", err)
	}
	if done, err := q.Destroy(ctx, path); !done || err != nil {
		t.Errorf("destroy: %v %v", done, err)
	}
}
