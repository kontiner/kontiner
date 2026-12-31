package volume

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

// A standby copy of a volume is a read-only snapshot on a second node. Both
// nodes keep the last one that both have, so the next needs only what changed:
//
//	active node                       standby node
//	                                  StandbyCopies: what is there
//	SendStandby takes a snapshot and
//	sends the changes since a copy
//	that both have                    ReceiveStandby
//
// They are in .standby/VOLUME/ beside the volumes, on the same filesystem. That
// is no volume name, so nothing takes a copy for the volume. A copy counts only
// with its record, NAME.json, which is written last.

// StandbyCopy describes a copy. The same name on two nodes is the same data.
type StandbyCopy struct {
	Name       string    `json:"name"`
	VolumeID   string    `json:"volumeID"`
	Generation uint64    `json:"generation"`
	TakenAt    time.Time `json:"takenAt"`
	// Of the volume, for PromoteStandby.
	CreatedAt  time.Time `json:"createdAt,omitzero"`
	Unprepared bool      `json:"unprepared,omitempty"`
}

func (c StandbyCopy) validate() error {
	if !nameRE.MatchString(c.Name) {
		return fmt.Errorf("invalid name %q of a standby copy", c.Name)
	}
	if c.VolumeID == "" {
		return fmt.Errorf("standby copy %s names no volume", c.Name)
	}
	return nil
}

const standbyRecord = ".json"

func (s Store) standbyDir(name string) string { return filepath.Join(s.root, ".standby", name) }

// StandbyCopies lists the complete copies of a volume here, oldest first.
func (s Store) StandbyCopies(name string) ([]StandbyCopy, error) {
	if err := ValidateName(name); err != nil {
		return nil, err
	}
	ents, err := os.ReadDir(s.standbyDir(name))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []StandbyCopy
	for _, e := range ents {
		base, ok := strings.CutSuffix(e.Name(), standbyRecord)
		if !ok {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(s.standbyDir(name), e.Name()))
		if err != nil {
			return nil, err
		}
		var c StandbyCopy
		if err := json.Unmarshal(raw, &c); err != nil || c.Name != base || c.validate() != nil {
			continue // a damaged record is no record: the copy is made again
		}
		if _, err := os.Lstat(filepath.Join(s.standbyDir(name), base)); err != nil {
			continue
		}
		out = append(out, c)
	}
	slices.SortFunc(out, func(a, b StandbyCopy) int { return a.TakenAt.Compare(b.TakenAt) })
	return out, nil
}

// StandbyVolumes are the volumes that something of a standby copy is here of.
func (s Store) StandbyVolumes() ([]string, error) {
	return Store{root: filepath.Join(s.root, ".standby")}.Names()
}

// recordStandby makes a copy count, once its data is on disk.
func (s Store) recordStandby(name string, c StandbyCopy) error {
	raw, err := json.Marshal(c)
	if err != nil {
		return err
	}
	dir := s.standbyDir(name)
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	if err := unix.Syncfs(int(d.Fd())); err != nil {
		return err
	}
	tmp := filepath.Join(dir, c.Name+".tmp")
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(dir, c.Name+standbyRecord)); err != nil {
		return err
	}
	return unix.Syncfs(int(d.Fd()))
}

// DropStandby removes the copies of a volume here except those named in keep,
// and whatever an interrupted send or receive left. The volume itself is not
// touched.
func (s Store) DropStandby(ctx context.Context, name string, keep ...string) error {
	if err := ValidateName(name); err != nil {
		return err
	}
	dir := s.standbyDir(name)
	ents, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var errs []error
	// Records first: without its data a copy must not count.
	for _, records := range []bool{true, false} {
		for _, e := range ents {
			base, isRecord := strings.CutSuffix(e.Name(), standbyRecord)
			if isRecord != records || slices.Contains(keep, base) {
				continue
			}
			p := filepath.Join(dir, e.Name())
			if e.IsDir() {
				if err := s.sv.Delete(ctx, p); err != nil {
					errs = append(errs, err)
				}
				continue
			}
			if err := os.Remove(p); err != nil {
				errs = append(errs, err)
			}
		}
	}
	_ = os.Remove(dir) // only when nothing is kept
	return errors.Join(errs...)
}

// StandbyChannel carries a send stream to the standby node, and returns nil
// once ReceiveStandby has succeeded there.
type StandbyChannel func(ctx context.Context, r io.Reader, c StandbyCopy) error

// SendStandby copies a volume, which can be in use, to its standby node. there
// is what StandbyCopies says on that node. The copy is what a power cut would
// leave. full reports that the whole volume was sent, because the two nodes had
// no copy in common. Only one may run at a time for a volume.
func (s Store) SendStandby(ctx context.Context, snap Snapshotter, stream BtrfsStream, name string, there []StandbyCopy, to StandbyChannel) (c StandbyCopy, full bool, err error) {
	v, err := s.Get(name)
	if err != nil {
		return c, false, err
	}
	if v.PendingMove != "" {
		return c, false, fmt.Errorf("volume %s is an unconfirmed copy of move %s", name, v.PendingMove)
	}
	here, err := s.StandbyCopies(name)
	if err != nil {
		return c, false, err
	}
	base := ""
	for _, h := range here { // the newest that both have
		if h.VolumeID == v.ID && slices.ContainsFunc(there, func(t StandbyCopy) bool { return t.Name == h.Name && t.VolumeID == h.VolumeID }) {
			base = h.Name
		}
	}
	// What a failed round left goes only now: the standby node may have
	// received it although nobody heard so, and then it is the one in common.
	if err := s.DropStandby(ctx, name, base); err != nil {
		return c, false, err
	}
	dir := s.standbyDir(name)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return c, false, err
	}
	id, err := newID()
	if err != nil {
		return c, false, err
	}
	c = StandbyCopy{Name: id, VolumeID: v.ID, Generation: v.Generation, TakenAt: time.Now().UTC(), CreatedAt: v.CreatedAt, Unprepared: v.Unprepared}
	if err := c.validate(); err != nil {
		return c, false, err
	}
	path, parent := filepath.Join(dir, c.Name), ""
	if base != "" {
		parent = filepath.Join(dir, base)
	}
	if err := snap.Snapshot(ctx, s.Path(name), path); err != nil {
		return c, false, fmt.Errorf("snapshot: %w", err)
	}
	if err := s.recordStandby(name, c); err != nil {
		return c, false, err
	}
	err = BtrfsReplicator{Stream: stream, Parent: parent, Channel: func(ctx context.Context, r io.Reader, _, _ string) error {
		return to(ctx, r, c)
	}}.Replicate(ctx, path, "")
	if err != nil {
		return c, base == "", err
	}
	return c, base == "", s.DropStandby(ctx, name, c.Name)
}

// ReceiveStandby receives copy c of a volume from r. The copies that are here
// already stay until it is complete, and go after that. r must end with an
// error, not with io.EOF, when it was cut. Only one may run at a time for a
// volume.
func (s Store) ReceiveStandby(ctx context.Context, stream BtrfsStream, name string, c StandbyCopy, r io.Reader) error {
	if err := c.validate(); err != nil {
		return err
	}
	if s.Exists(name) {
		// It is the volume, or was until a failover: not for a copy to decide.
		return fmt.Errorf("%w: %s", ErrDestExists, name)
	}
	here, err := s.StandbyCopies(name)
	if err != nil {
		return err
	}
	var keep []string
	for _, h := range here {
		if h.Name == c.Name {
			return s.DropStandby(ctx, name, c.Name) // received before
		}
		keep = append(keep, h.Name)
	}
	if err := s.DropStandby(ctx, name, keep...); err != nil {
		return fmt.Errorf("remove an earlier attempt: %w", err)
	}
	dir := s.standbyDir(name)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	in := &cutReader{r: r}
	err = stream.receive(ctx, in, dir)
	if err == nil { // btrfs may have what it needs before the stream ends
		_, err = io.Copy(io.Discard, in)
	}
	if in.err != nil {
		err = errors.Join(in.err, err)
	}
	if err == nil {
		if _, serr := os.Lstat(filepath.Join(dir, c.Name)); serr != nil {
			err = fmt.Errorf("the stream did not contain %s: %w", c.Name, serr)
		}
	}
	if err == nil {
		err = s.recordStandby(name, c)
	}
	if err != nil {
		return errors.Join(err, s.DropStandby(context.WithoutCancel(ctx), name, keep...))
	}
	return s.DropStandby(ctx, name, c.Name)
}

// cutReader remembers an error other than the end of the stream, which the
// btrfs tool does not see: to it a cut stream just ends.
type cutReader struct {
	r   io.Reader
	err error
}

func (c *cutReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	if err != nil && !errors.Is(err, io.EOF) {
		c.err = err
	}
	return n, err
}

// Cloner makes a writable snapshot, as BtrfsSnapshotter does.
type Cloner interface {
	Clone(ctx context.Context, srcPath, destPath string) error
}

// PromoteStandby makes the volume, at the given generation, from the newest
// copy here. It is for a volume whose node is lost: what was written after the
// copy is lost too. The copy stays: the lost node has the same, so once it is
// back it needs only what changed since. Doing it again changes nothing.
func (s Store) PromoteStandby(ctx context.Context, cl Cloner, name, node string, generation uint64) (StandbyCopy, error) {
	here, err := s.StandbyCopies(name)
	if err != nil {
		return StandbyCopy{}, err
	}
	if s.Exists(name) {
		v, err := s.Get(name)
		if err == nil && v.Generation != generation {
			err = fmt.Errorf("%w: %s at generation %d, not %d", ErrDestExists, name, v.Generation, generation)
		}
		return StandbyCopy{}, err
	}
	if len(here) == 0 {
		return StandbyCopy{}, fmt.Errorf("no standby copy of volume %s is here", name)
	}
	c := here[len(here)-1]
	if err := os.MkdirAll(filepath.Join(s.root, name), 0o700); err != nil {
		return c, err
	}
	// Without metadata it is what an interrupted attempt left, not a volume.
	if _, err := os.Lstat(s.Path(name)); err == nil {
		if err := s.sv.Delete(ctx, s.Path(name)); err != nil {
			return c, fmt.Errorf("remove an earlier attempt: %w", err)
		}
	}
	if err := cl.Clone(ctx, filepath.Join(s.standbyDir(name), c.Name), s.Path(name)); err != nil {
		return c, fmt.Errorf("snapshot: %w", err)
	}
	if err := s.sync(name); err != nil {
		return c, err
	}
	if err := s.writeMeta(Volume{Name: name, ID: c.VolumeID, OwnerNode: node, Generation: generation, CreatedAt: c.CreatedAt, Unprepared: c.Unprepared}); err != nil {
		return c, err
	}
	return c, s.sync(name)
}
