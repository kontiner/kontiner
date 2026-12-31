package master

import (
	"bytes"
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/savana-id/kontiner/internal/cluster"
)

func TestRestoreNeedsStoppedMasters(t *testing.T) {
	srv := t.TempDir()
	host, err := Bootstrap(srv)
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()
	ep, err := os.ReadFile(etcdDir(srv) + ".endpoint")
	if err != nil {
		t.Fatal(err)
	}
	so := StoreOptions{EtcdEndpoints: []string{string(ep)}}
	dir := t.TempDir()
	m, err := BootstrapWith(dir, so)
	if err != nil {
		t.Fatal(err)
	}
	m.started = time.Time{}
	if err := m.Lead(context.Background(), "m1", nil); err != nil {
		t.Fatal(err)
	}
	if time.Since(m.started) > time.Minute {
		t.Error("a new leader takes nodes for silent that reported to the old one")
	}
	if err := m.Nodes.Register(cluster.Node{Name: "w1"}); err != nil {
		t.Fatal(err)
	}
	var b bytes.Buffer
	if err := BackupWith(dir, so, &b); err != nil {
		t.Fatal(err)
	}
	if _, err := RestoreWith(dir, so, bytes.NewReader(b.Bytes())); err == nil || !strings.Contains(err.Error(), `master "m1" runs on this etcd`) {
		t.Errorf("restore under a running master: %v", err)
	}
	m.Close()
	if _, err := RestoreWith(dir, so, bytes.NewReader(b.Bytes())); err != nil {
		t.Error(err)
	}
}
