package master

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/savana-id/kontiner/internal/ca"
	"github.com/savana-id/kontiner/internal/enroll"
	"github.com/savana-id/kontiner/internal/store"
)

func TestCopyMasterKeys(t *testing.T) {
	from, to := t.TempDir(), t.TempDir()
	old, err := Bootstrap(from)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	pub, err := RequestKeys(to)
	if err != nil {
		t.Fatal(err)
	}
	if again, err := RequestKeys(to); err != nil || again != pub {
		t.Errorf("asked again: %q %v", again, err)
	}
	adm, err := OpenAdmin(from, StoreOptions{}) // while the master runs
	if err != nil {
		t.Fatal(err)
	}
	defer adm.Close()
	var b bytes.Buffer
	if err := adm.ExportKeys(pub, &b); err != nil {
		t.Fatal(err)
	}
	secrets, _ := os.ReadFile(secretsKeyPath(from))
	key, _ := os.ReadFile(filepath.Join(pkiDir(from), "ca.key"))
	if len(secrets) != 32 || bytes.Contains(b.Bytes(), secrets) || bytes.Contains(b.Bytes(), key[40:80]) {
		t.Fatal("the export holds a key in plain text")
	}
	fp := ca.Fingerprint(old.CA.Cert)

	stranger := t.TempDir()
	if _, err := ImportKeys(stranger, bytes.NewReader(b.Bytes()), fp); err == nil || !strings.Contains(err.Error(), "keys request first") {
		t.Errorf("without a request: %v", err)
	}
	if _, err := RequestKeys(stranger); err != nil {
		t.Fatal(err)
	}
	if _, err := ImportKeys(stranger, bytes.NewReader(b.Bytes()), fp); err == nil || !strings.Contains(err.Error(), "not encrypted for this master") {
		t.Errorf("another master reads them: %v", err)
	}
	if _, err := ImportKeys(to, bytes.NewReader(b.Bytes()), "sha256:00"); err == nil || !strings.Contains(err.Error(), "another cluster") {
		t.Errorf("wrong CA: %v", err)
	}
	if _, err := ImportKeys(to, bytes.NewReader(b.Bytes()[:b.Len()-5]), fp); err == nil {
		t.Error("a file that was cut off is accepted")
	}
	if _, err := os.Stat(pkiDir(to)); err == nil {
		t.Fatal("a refused import left keys")
	}
	// As if it was interrupted before its last step.
	if err := os.WriteFile(secretsKeyPath(to), secrets, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ImportKeys(to, bytes.NewReader(b.Bytes()), fp); err != nil {
		t.Fatal(err)
	}
	for what, o := range map[string]StoreOptions{"alone": {}, "with an address": {Peers: &EtcdPeers{Name: "m2", Address: "127.0.0.1:1"}}} {
		if m, err := BootstrapWith(to, o); err == nil || !strings.Contains(err.Error(), "has not joined it") {
			m.Close()
			t.Errorf("%s, it started a cluster of its own: %v", what, err)
		}
	}
	for _, name := range []string{"secrets.key", "pki/ca.key", "pki/ca.crt", "pki/etcd/ca.key", "pki/etcd/ca.crt"} {
		a, aerr := os.ReadFile(filepath.Join(from, "master", name))
		c, cerr := os.ReadFile(filepath.Join(to, "master", name))
		if aerr != nil || cerr != nil || !bytes.Equal(a, c) {
			t.Errorf("%s differs: %v %v", name, aerr, cerr)
		}
		if fi, err := os.Stat(filepath.Join(to, "master", name)); err != nil || !strings.HasSuffix(name, ".crt") && fi.Mode().Perm() != 0o600 {
			t.Errorf("%s: %v %v", name, fi, err)
		}
	}
	if _, err := os.Stat(importKeyPath(to)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the key of the transfer is still there: %v", err)
	}
	for what, err := range map[string]error{
		"import": func() error { _, err := ImportKeys(to, bytes.NewReader(b.Bytes()), fp); return err }(),
		"ask":    func() error { _, err := RequestKeys(to); return err }(),
	} {
		if err == nil || !strings.Contains(err.Error(), "a master already") {
			t.Errorf("%s again: %v", what, err)
		}
	}
}

func TestOneOfSeveralNeedsKeys(t *testing.T) {
	m, err := BootstrapWith(t.TempDir(), StoreOptions{Peers: &EtcdPeers{Name: "m1", Address: "127.0.0.1:1",
		Join: map[string]string{"m2": "127.0.0.1:2"}}})
	if err == nil || !strings.Contains(err.Error(), "kt master keys") {
		m.Close()
		t.Errorf("made a CA of its own: %v", err)
	}
}

func TestAsOwner(t *testing.T) {
	dir := t.TempDir()
	if err := asOwner(dir); err != nil {
		t.Errorf("as the owner: %v", err)
	}
	if os.Geteuid() == 0 {
		t.Skip("the directory belongs to root")
	}
	geteuid = func() int { return 0 }
	defer func() { geteuid = os.Geteuid }()
	if _, err := RequestKeys(dir); err == nil || !strings.Contains(err.Error(), "belongs to the user of the master") {
		t.Errorf("as root: %v", err)
	}
}

// Tokens of an earlier version go on working, once, and none survives a restore.
func TestTokensInState(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "master"), 0o700); err != nil {
		t.Fatal(err)
	}
	was := enroll.NewStore(store.NewMemKV())
	open, _, _ := was.Issue(time.Hour)
	used, _, _ := was.Issue(time.Hour)
	if _, err := was.Redeem(used, "a"); err != nil {
		t.Fatal(err)
	}
	all, _ := was.List()
	raw, _ := json.Marshal(all)
	if err := os.WriteFile(tokensPath(dir), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	m, err := Bootstrap(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Tokens.Redeem(used, "b"); !errors.Is(err, enroll.ErrRedeemed) {
		t.Errorf("a used token: %v", err)
	}
	var before bytes.Buffer
	if err := Backup(dir, &before); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Tokens.Redeem(open, "b"); err != nil {
		t.Errorf("a token of before: %v", err)
	}
	if _, err := os.Stat(tokensPath(dir)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the file is still there: %v", err)
	}
	m.Close()
	if _, err := Restore(dir, &before); err != nil {
		t.Fatal(err)
	}
	if m, err = Bootstrap(dir); err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if _, err := m.Tokens.Redeem(open, "c"); !errors.Is(err, enroll.ErrNotFound) {
		t.Errorf("a used token works again after a restore: %v", err)
	}
}
