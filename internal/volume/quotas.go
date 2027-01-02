package volume

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

// clearEvery is how often the quota groups of deleted subvolumes are removed.
// The kernel keeps them, and counts with them.
const clearEvery = time.Hour

// Quotas limits how much Btrfs subvolumes hold: volumes, and the files of
// instances. Quotas slow snapshots down, so they are turned on for the
// filesystem only with the first limit, and never off again.
type Quotas struct {
	Log io.Writer
	// Run replaces the btrfs tool in tests.
	Run func(ctx context.Context, args ...string) error
	// Dir replaces /sys/fs/btrfs in tests, and Subvolume the lookup.
	Dir       string
	Subvolume func(path string) (fsid string, id uint64, err error)

	mu      sync.Mutex
	cleared time.Time
}

func (q *Quotas) run(ctx context.Context, args ...string) error {
	if q.Run != nil {
		return q.Run(ctx, args...)
	}
	var out bytes.Buffer
	cmd := exec.CommandContext(ctx, "btrfs", args...)
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("btrfs %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(out.String()))
	}
	return nil
}

// groups returns the directory of the filesystem's quota groups, and the ID of
// the subvolume at path.
func (q *Quotas) groups(path string) (string, uint64, error) {
	find := q.Subvolume
	if find == nil {
		find = subvolume
	}
	fsid, id, err := find(path)
	if errors.Is(err, ErrNoUsage) {
		return "", 0, fmt.Errorf("%s is not a Btrfs subvolume, so its size cannot be limited", path)
	}
	dir := q.Dir
	if dir == "" {
		dir = "/sys/fs/btrfs"
	}
	return filepath.Join(dir, fsid, "qgroups"), id, err
}

// Count makes sure that quotas are on for the filesystem of path, so that
// Store.Usage works once the kernel has counted what is there.
func (q *Quotas) Count(ctx context.Context, path string) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	dir, _, err := q.groups(path)
	if err != nil {
		return err
	}
	return q.enable(ctx, dir, path)
}

func (q *Quotas) enable(ctx context.Context, dir, path string) error {
	if _, err := os.Stat(dir); err == nil {
		if time.Since(q.cleared) >= clearEvery {
			q.cleared = time.Now()
			_ = q.run(ctx, "qgroup", "clear-stale", path) // not in older versions of the tool
		}
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := q.run(ctx, "quota", "enable", path); err != nil {
		return err
	}
	q.cleared = time.Now()
	if q.Log != nil {
		fmt.Fprintln(q.Log, "worker: turned Btrfs quotas on: a volume or an instance here has a storage limit (snapshots take longer)")
	}
	return nil
}

// Limit sets the most that the subvolume at path may hold, 0 for no limit. It
// changes nothing when that is the limit already.
func (q *Quotas) Limit(ctx context.Context, path string, limit int64) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	dir, id, err := q.groups(path)
	if err != nil {
		return err
	}
	if limit == 0 {
		if _, err := os.Stat(dir); errors.Is(err, os.ErrNotExist) {
			return nil // quotas are off
		}
	}
	if err := q.enable(ctx, dir, path); err != nil {
		return err
	}
	group := filepath.Join(dir, fmt.Sprintf("0_%d", id))
	flags, ferr := readNumber(filepath.Join(group, "limit_flags"))
	cur, cerr := readNumber(filepath.Join(group, "max_referenced"))
	if ferr == nil && cerr == nil {
		if flags&limitReferenced == 0 {
			cur = 0
		}
		if cur == uint64(limit) {
			return nil
		}
	}
	to := "none"
	if limit > 0 {
		to = strconv.FormatInt(limit, 10)
	}
	return q.run(ctx, "qgroup", "limit", to, path)
}

// Create makes an empty subvolume at dest.
func (q *Quotas) Create(ctx context.Context, dest string) error {
	return q.run(ctx, "subvolume", "create", dest)
}

// Measure returns what the subvolume at path holds, and its limit.
func (q *Quotas) Measure(path string) (used, limit uint64, err error) {
	dir, id, err := q.groups(path)
	if err != nil {
		return 0, 0, err
	}
	u, err := readQgroup(dir, id)
	if err != nil {
		return 0, 0, err
	}
	if u.UsedBytes == nil || u.LimitBytes == nil {
		return 0, 0, ErrNoUsage
	}
	return *u.UsedBytes, *u.LimitBytes, nil
}

// Destroy deletes the subvolume at dest, and reports false when there is none.
func (q *Quotas) Destroy(ctx context.Context, dest string) (bool, error) {
	find := q.Subvolume
	if find == nil {
		find = subvolume
	}
	switch _, _, err := find(dest); {
	case errors.Is(err, os.ErrNotExist), errors.Is(err, ErrNoUsage):
		return false, nil
	case err != nil:
		return false, err
	}
	return true, q.run(ctx, "subvolume", "delete", dest)
}
