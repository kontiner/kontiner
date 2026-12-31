package volume

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

type standbyLab struct {
	t        *testing.T
	a, b     Store // the active and the standby node
	snap     Snapshotter
	stream   BtrfsStream
	sent     int64
	loseAck  bool  // the copy arrives, but the active node does not hear it
	cutAfter int64 // the connection breaks after so many bytes
}

func newStandbyLab(t *testing.T, dir string, stream BtrfsStream) *standbyLab {
	sv := BtrfsSubvolumer{Binary: stream.Binary}
	return &standbyLab{t: t, a: NewStore(filepath.Join(dir, "a"), sv), b: NewStore(filepath.Join(dir, "b"), sv),
		snap: BtrfsSnapshotter{sv}, stream: stream}
}

type countReader struct {
	r   io.Reader
	n   *int64
	cut int64
}

func (c countReader) Read(p []byte) (int, error) {
	if c.cut > 0 && *c.n >= c.cut {
		return 0, io.ErrUnexpectedEOF
	}
	if c.cut > 0 {
		p = p[:min(int64(len(p)), c.cut-*c.n)]
	}
	n, err := c.r.Read(p)
	*c.n += int64(n)
	return n, err
}

func (l *standbyLab) round() (StandbyCopy, bool, error) {
	l.t.Helper()
	there, err := l.b.StandbyCopies("data")
	if err != nil {
		l.t.Fatal(err)
	}
	l.sent = 0
	return l.a.SendStandby(context.Background(), l.snap, l.stream, "data", there, func(ctx context.Context, r io.Reader, c StandbyCopy) error {
		err := l.b.ReceiveStandby(ctx, l.stream, "data", c, countReader{r, &l.sent, l.cutAfter})
		if err == nil && l.loseAck {
			return errors.New("connection lost")
		}
		return err
	})
}

func (l *standbyLab) write(content string) {
	l.t.Helper()
	if err := os.WriteFile(filepath.Join(l.a.Path("data"), "file.txt"), []byte(content), 0o644); err != nil {
		l.t.Fatal(err)
	}
}

// holds checks that the standby node has one copy, with this content.
func (l *standbyLab) holds(content string) {
	l.t.Helper()
	cs, err := l.b.StandbyCopies("data")
	if err != nil || len(cs) != 1 {
		l.t.Fatalf("copies on the standby node: %+v %v", cs, err)
	}
	got, err := os.ReadFile(filepath.Join(l.b.standbyDir("data"), cs[0].Name, "file.txt"))
	if err != nil || string(got) != content {
		l.t.Errorf("standby copy holds %q %v, want %q", got, err, content)
	}
	if ents, _ := os.ReadDir(l.b.standbyDir("data")); len(ents) != 2 {
		l.t.Errorf("left on the standby node: %v", ents)
	}
	if vs, _ := l.b.Names(); len(vs) != 0 {
		l.t.Errorf("the copy shows as a volume: %v", vs)
	}
}

func (l *standbyLab) must(wantFull bool) {
	l.t.Helper()
	if _, full, err := l.round(); err != nil || full != wantFull {
		l.t.Fatalf("round: full %v (want %v), %v", full, wantFull, err)
	}
}

// scenario runs with the fake tool and with the real one.
func (l *standbyLab) scenario() {
	l.t.Helper()
	ctx := context.Background()
	seedVolume(l.t, l.a, "data", "node-a", "one")
	l.must(true)
	l.holds("one")

	l.write("two")
	l.must(false)
	l.holds("two")

	// The copy arrived and nobody heard so: it is still the one in common.
	l.write("three")
	l.loseAck = true
	if _, _, err := l.round(); err == nil {
		l.t.Fatal("a lost confirmation is no success")
	}
	l.loseAck = false
	l.holds("three")
	l.write("four")
	l.must(false)
	l.holds("four")

	// The connection breaks: the copy before stays, and serves as the base.
	l.write("five")
	l.cutAfter = 60
	if _, _, err := l.round(); err == nil || !strings.Contains(err.Error(), io.ErrUnexpectedEOF.Error()) {
		l.t.Fatalf("cut stream: %v", err)
	}
	l.cutAfter = 0
	l.holds("four")
	l.must(false)
	l.holds("five")

	// The standby node lost its copy: all of it again.
	if err := l.b.DropStandby(ctx, "data"); err != nil {
		l.t.Fatal(err)
	}
	l.must(true)
	l.holds("five")

	// Another volume of the same name has nothing in common with the copy.
	if err := l.a.Delete(ctx, "data"); err != nil {
		l.t.Fatal(err)
	}
	seedVolume(l.t, l.a, "data", "node-a", "new")
	l.must(true)
	l.holds("new")
	if cs, _ := l.a.StandbyCopies("data"); len(cs) != 1 {
		l.t.Errorf("snapshots on the active node: %+v", cs)
	}
}

// failover makes the volume on b, and copies it back to a.
func (l *standbyLab) failover() {
	l.t.Helper()
	ctx := context.Background()
	cl := l.snap.(Cloner)
	if _, err := l.b.PromoteStandby(ctx, cl, "other", "node-b", 2); err == nil {
		l.t.Error("a volume without a copy")
	}
	// An attempt that was interrupted before the metadata was written.
	if err := l.b.sv.Create(ctx, l.b.Path("data")); err != nil {
		if err = os.MkdirAll(filepath.Dir(l.b.Path("data")), 0o700); err == nil {
			err = l.b.sv.Create(ctx, l.b.Path("data"))
		}
		if err != nil {
			l.t.Fatal(err)
		}
	}
	for range 2 {
		if _, err := l.b.PromoteStandby(ctx, cl, "data", "node-b", 2); err != nil {
			l.t.Fatal(err)
		}
	}
	was, _ := l.a.Get("data")
	if v, err := l.b.Get("data"); err != nil || v.Generation != 2 || v.OwnerNode != "node-b" || v.ID != was.ID || !v.CreatedAt.Equal(was.CreatedAt) {
		l.t.Errorf("volume on b: %+v %v", v, err)
	}
	if got := readFile(l.t, l.b, "data"); got != "new" {
		l.t.Errorf("b has %q", got)
	}
	if _, err := l.b.PromoteStandby(ctx, cl, "data", "node-b", 3); !errors.Is(err, ErrDestExists) {
		l.t.Errorf("another generation: %v", err)
	}
	if err := l.a.Delete(ctx, "data"); err != nil {
		l.t.Fatal(err)
	}
	l.a, l.b = l.b, l.a
	l.write("back")
	l.must(false) // both still have the copy that b went on from
	l.holds("back")
}

func TestStandby(t *testing.T) {
	l := newStandbyLab(t, t.TempDir(), fakeStream(t, ""))
	l.scenario()
	l.failover()
}

// A volume here must never be replaced by a copy.
func TestStandbyRefusedBesideTheVolume(t *testing.T) {
	l := newStandbyLab(t, t.TempDir(), fakeStream(t, ""))
	seedVolume(t, l.a, "data", "node-a", "one")
	seedVolume(t, l.b, "data", "node-b", "other")
	if _, _, err := l.round(); !errors.Is(err, ErrDestExists) {
		t.Errorf("err = %v", err)
	}
	if readFile(t, l.b, "data") != "other" {
		t.Error("the volume changed")
	}
}

func TestStandbyFailuresKeepTheLastCopy(t *testing.T) {
	for _, fail := range []string{"send", "receive"} {
		l := newStandbyLab(t, t.TempDir(), fakeStream(t, ""))
		seedVolume(t, l.a, "data", "node-a", "one")
		l.must(true)
		l.write("two")
		t.Setenv("FAKE_FAIL", fail)
		if _, _, err := l.round(); err == nil || !strings.Contains(err.Error(), "ERROR") {
			t.Errorf("%s: %v", fail, err)
		}
		t.Setenv("FAKE_FAIL", "")
		l.holds("one")
		l.must(false)
		l.holds("two")
	}
}

// TestStandbySmoke uses the real btrfs tool, and checks that only what changed
// is sent. Run as root with KONTINER_RUNC_SMOKE=1 and KONTINER_SMOKE_DIR on Btrfs.
func TestStandbySmoke(t *testing.T) {
	base := os.Getenv("KONTINER_SMOKE_DIR")
	if os.Getenv("KONTINER_RUNC_SMOKE") != "1" || os.Geteuid() != 0 || base == "" {
		t.Skip("run as root with KONTINER_RUNC_SMOKE=1 and KONTINER_SMOKE_DIR on Btrfs")
	}
	var fs syscall.Statfs_t
	if err := syscall.Statfs(base, &fs); err != nil || fs.Type != btrfsMagic {
		t.Fatalf("%s is not on Btrfs", base)
	}
	dir, err := os.MkdirTemp(base, "standby-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cleanupSubvolumes(t, dir) })
	l := newStandbyLab(t, filepath.Join(dir, "1"), BtrfsStream{})
	l.scenario()
	l.failover()

	l = newStandbyLab(t, filepath.Join(dir, "2"), BtrfsStream{})
	seedVolume(t, l.a, "data", "node-a", "one")
	big := make([]byte, 32<<20)
	for i := range big {
		big[i] = byte(i * 7 >> 3)
	}
	file := filepath.Join(l.a.Path("data"), "pages")
	if err := os.WriteFile(file, big, 0o640); err != nil {
		t.Fatal(err)
	}
	os.Chown(file, 100999, 100999)
	l.must(true)
	full := l.sent
	f, err := os.OpenFile(file, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	for i := range int64(20) {
		f.WriteAt([]byte(strings.Repeat("x", 8192)), i<<20)
	}
	f.Close()
	l.must(false)
	t.Logf("32 MiB: sent %d bytes, then %d for 160 KiB changed", full, l.sent)
	if full < 32<<20 || l.sent > 1<<20 {
		t.Errorf("sent %d, then %d", full, l.sent)
	}
	cs, _ := l.b.StandbyCopies("data")
	copyDir := filepath.Join(l.b.standbyDir("data"), cs[0].Name)
	want, err1 := DigestVolume(context.Background(), filepath.Join(l.a.standbyDir("data"), cs[0].Name), nil)
	got, err2 := DigestVolume(context.Background(), copyDir, nil)
	if err1 != nil || err2 != nil || got != want {
		t.Errorf("the copy differs: %v %v", err1, err2)
	}
	if out, _ := exec.Command("btrfs", "property", "get", "-ts", copyDir, "ro").CombinedOutput(); string(out) != "ro=true\n" {
		t.Errorf("the copy is writable: %s", out)
	}
}
