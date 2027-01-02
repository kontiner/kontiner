package executor

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/savana-id/kontiner/internal/podnet"
)

// CPUCores reads CgroupRoot/CgroupParent/<id>/cpu.stat; the first read has
// no rate yet.
func TestCPUCoresReadsInstanceCgroup(t *testing.T) {
	root := t.TempDir()
	e := New(Config{Dir: t.TempDir(), CgroupRoot: root})
	id := "shop-web-0123abcd"
	dir := filepath.Join(root, "kontiner", id)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	write := func(usec string) {
		if err := os.WriteFile(filepath.Join(dir, "cpu.stat"), []byte("usage_usec "+usec+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("1000")
	if _, ok := e.CPUCores(id); ok {
		t.Fatal("rate on the first sample")
	}
	write("2000000")
	if c, ok := e.CPUCores(id); !ok || c <= 0 {
		t.Fatalf("second sample: %v %v", c, ok)
	}
	if _, ok := e.CPUCores("../escape"); ok {
		t.Error("read outside the cgroup parent")
	}
	if _, ok := e.CPUCores("shop-web-ffffffff"); ok {
		t.Error("rate for a missing cgroup")
	}
}

// The host end of the veth pair receives what the instance sends.
func TestTraffic(t *testing.T) {
	root, id := t.TempDir(), "shop-web-0123abcd"
	dir := filepath.Join(root, podnet.VethName(id), "statistics")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	for name, v := range map[string]string{"rx_bytes": "100\n", "tx_bytes": "2000\n"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(v), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	e := New(Config{Dir: t.TempDir(), NetRoot: root, Net: &podnet.Network{}})
	if received, sent, ok := e.Traffic(id); received != 2000 || sent != 100 || !ok {
		t.Errorf("got %d, %d, %v", received, sent, ok)
	}
	if _, _, ok := e.Traffic("shop-web-ffffffff"); ok {
		t.Error("traffic without an interface")
	}
	if _, _, ok := New(Config{Dir: t.TempDir(), NetRoot: root}).Traffic(id); ok {
		t.Error("traffic without a network")
	}
	if _, ok := e.StorageBytes(id); ok {
		t.Error("storage of an unknown instance")
	}
}
