package master

import (
	"bytes"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/savana-id/kontiner/internal/cluster"
	"github.com/savana-id/kontiner/internal/version"
	"github.com/savana-id/kontiner/internal/worker"
)

// The system worker's directory is lost with the master host. The one of the
// new host has another key, and gets in only after a restore with NewHost.
func TestRestoreOnNewHostReplacesSystemWorker(t *testing.T) {
	dir := t.TempDir()
	open := func() *Master {
		t.Helper()
		m, err := Bootstrap(dir)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { m.Close() })
		return m
	}
	enroll := func(m *Master) error {
		t.Helper()
		_, csr, err := worker.GenerateCSR(cluster.SystemWorkerName)
		if err != nil {
			t.Fatal(err)
		}
		_, err = m.EnrollSystemWorker(StoreOptions{}, csr, cluster.Node{Arch: "amd64", AgentVersion: version.Version})
		return err
	}
	m := open()
	if err := enroll(m); err != nil {
		t.Fatal(err)
	}
	if _, err := m.ReportStatus(cluster.SystemWorkerName, cluster.Report{AgentVersion: version.Version, At: time.Now(),
		Volumes: []string{"grafana-data"}, Features: []string{cluster.FeatureRestoreHold}}); err != nil {
		t.Fatal(err)
	}
	var backup bytes.Buffer
	if err := Backup(dir, &backup); err != nil {
		t.Fatal(err)
	}
	m.Close()

	if _, err := RestoreChecked(dir, StoreOptions{}, bytes.NewReader(backup.Bytes()), RestoreOptions{}); err != nil {
		t.Fatal(err)
	}
	m = open()
	if err := enroll(m); err == nil || !strings.Contains(err.Error(), "--new-host") {
		t.Errorf("another key after a plain restore: %v", err)
	}
	m.Close()

	res, err := RestoreChecked(dir, StoreOptions{}, bytes.NewReader(backup.Bytes()), RestoreOptions{NewHost: true})
	if err != nil || !slices.Equal(res.LostVolumes, []string{"grafana-data"}) {
		t.Fatalf("%+v %v", res, err)
	}
	m = open()
	if err := enroll(m); err != nil {
		t.Errorf("the new host's system worker: %v", err)
	}
	if err := enroll(m); err == nil {
		t.Error("a second key was accepted")
	}
	if st, err := m.RestoreHoldStatus(); err != nil || !slices.Equal(st.Waiting, []string{cluster.SystemWorkerName}) {
		t.Errorf("the hold must wait for it: %+v %v", st, err)
	}
}
