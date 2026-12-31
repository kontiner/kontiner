package master

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"filippo.io/age"

	"github.com/savana-id/kontiner/internal/ca"
)

// Several masters need the same keys: that of the cluster CA, that of the CA of
// the etcd members, and the one that encrypts Secrets. They never go through
// etcd, nor anywhere in plain text:
//
//  1. The new master makes a key pair for this one transfer (RequestKeys), and
//     shows the public half.
//  2. A master that has the keys encrypts them for it (ExportKeys).
//  3. The new one takes them (ImportKeys), and deletes the pair.

// keyBundle is what ExportKeys encrypts.
type keyBundle struct {
	Format  string  `json:"format"`
	Cluster keyPair `json:"clusterCA"`
	Etcd    keyPair `json:"etcdCA"`
	Secrets []byte  `json:"secretsKey"`
}

type keyPair struct {
	Cert []byte `json:"cert"`
	Key  []byte `json:"key"`
}

const (
	keyBundleFormat = "kontiner-master-keys/1"
	maxKeyBundle    = 1 << 20
)

func importKeyPath(dataDir string) string  { return filepath.Join(dataDir, "master", "import.key") }
func importedPath(dataDir string) string   { return filepath.Join(dataDir, "master", "keys-imported") }
func secretsKeyPath(dataDir string) string { return filepath.Join(dataDir, "master", "secrets.key") }

var geteuid = os.Geteuid // tests cannot run as root

// asOwner refuses to write in the master's directory as root when it belongs to
// another user: the master could not read the files.
func asOwner(dataDir string) error {
	if geteuid() != 0 {
		return nil
	}
	fi, err := os.Stat(filepath.Join(dataDir, "master"))
	if errors.Is(err, fs.ErrNotExist) {
		fi, err = os.Stat(dataDir)
	}
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if st, ok := fi.Sys().(*syscall.Stat_t); ok && st.Uid != 0 {
		return fmt.Errorf("%s belongs to the user of the master: run this as that user (after an installation with install.sh: sudo -u kontiner-master kt …)", dataDir)
	}
	return nil
}

// fresh refuses a data directory that is a master already.
func fresh(dataDir string) error {
	for _, p := range []string{pkiDir(dataDir), etcdDir(dataDir), secretsKeyPath(dataDir), statePath(dataDir)} {
		if _, err := os.Lstat(p); err == nil {
			return fmt.Errorf("%s exists: this is a master already, and its own keys would be lost. Use an empty data directory", p)
		} else if !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	return nil
}

// mustJoin refuses to start a master that has the keys of a cluster and no
// state: it would be another cluster with the same identity.
func mustJoin(dataDir string, o StoreOptions) error {
	if len(o.EtcdEndpoints) > 0 || o.Peers != nil && len(o.Peers.Join) > 0 {
		return nil
	}
	if _, err := os.Stat(importedPath(dataDir)); err != nil {
		return nil
	}
	if _, err := os.Stat(etcdDir(dataDir)); err == nil {
		return nil
	}
	return errors.New("this master has the keys of a cluster and has not joined it: add it there with kt master member add, and pass the --etcd-join that it shows")
}

// RequestKeys returns the public key to pass to ExportKeys on another master.
// Asked again, it returns the same one.
func RequestKeys(dataDir string) (string, error) {
	if err := errors.Join(asOwner(dataDir), fresh(dataDir)); err != nil {
		return "", err
	}
	id, err := importIdentity(dataDir)
	if err == nil {
		return id.Recipient().String(), nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return "", err
	}
	if id, err = age.GenerateX25519Identity(); err != nil {
		return "", err
	}
	if err := os.MkdirAll(filepath.Join(dataDir, "master"), 0o700); err != nil {
		return "", err
	}
	return id.Recipient().String(), writeAtomic(importKeyPath(dataDir), []byte(id.String()+"\n"), 0o600)
}

func importIdentity(dataDir string) (*age.X25519Identity, error) {
	raw, err := os.ReadFile(importKeyPath(dataDir))
	if err != nil {
		return nil, err
	}
	id, err := age.ParseX25519Identity(strings.TrimSpace(string(raw)))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", importKeyPath(dataDir), err)
	}
	return id, nil
}

// ExportKeys writes the keys of this master, encrypted for the public key that
// RequestKeys gave on another one. Keys that this cluster has not needed so far
// are made, so that both masters have the same.
func (m *Master) ExportKeys(to string, w io.Writer) error {
	rcpt, err := age.ParseX25519Recipient(strings.TrimSpace(to))
	if err != nil {
		return fmt.Errorf("the public key of the new master (from kt master keys request): %w", err)
	}
	if err := asOwner(m.DataDir); err != nil {
		return err
	}
	b := keyBundle{Format: keyBundleFormat}
	if b.Cluster, err = pairFrom(m.CA); err != nil {
		return err
	}
	members, existed, err := ca.LoadFrom(etcdPKIDir(m.DataDir))
	if err != nil {
		return fmt.Errorf("the CA of the etcd members: %w", err)
	}
	if !existed {
		if members, err = ca.Generate(etcdCACommonName); err != nil {
			return err
		}
		if err := members.SaveTo(etcdPKIDir(m.DataDir)); err != nil {
			return err
		}
	}
	if b.Etcd, err = pairFrom(members); err != nil {
		return err
	}
	if _, err := m.secretCipher(true); err != nil { // makes and checks it
		return fmt.Errorf("the key of the Secrets: %w", err)
	}
	if b.Secrets, err = os.ReadFile(secretsKeyPath(m.DataDir)); err != nil {
		return err
	}
	raw, err := json.Marshal(b)
	if err != nil {
		return err
	}
	enc, err := age.Encrypt(w, rcpt)
	if err != nil {
		return err
	}
	if _, err := enc.Write(raw); err != nil {
		return err
	}
	return enc.Close()
}

func pairFrom(c *ca.CA) (keyPair, error) {
	key, err := c.KeyPEM()
	return keyPair{c.CertPEM(), key}, err
}

func (p keyPair) load(what string) (*ca.CA, error) {
	if _, err := tls.X509KeyPair(p.Cert, p.Key); err != nil {
		return nil, fmt.Errorf("%s: %w", what, err)
	}
	c, err := ca.Load(p.Cert, p.Key)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", what, err)
	}
	return c, nil
}

// ImportKeys takes the keys that ExportKeys wrote for this master, and returns
// the cluster CA. Anyone can encrypt for the public key, so the fingerprint of
// that CA must match wantCA, which the other master shows. An import that was
// interrupted can be repeated.
func ImportKeys(dataDir string, r io.Reader, wantCA string) (*ca.CA, error) {
	if err := asOwner(dataDir); err != nil {
		return nil, err
	}
	if _, err := os.Lstat(pkiDir(dataDir)); err == nil {
		return nil, fresh(dataDir)
	}
	id, err := importIdentity(dataDir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, errors.New("no transfer was started here: run kt master keys request first, and export for the public key that it shows")
	}
	if err != nil {
		return nil, err
	}
	dec, err := age.Decrypt(r, id)
	if err != nil {
		return nil, fmt.Errorf("these keys are not encrypted for this master, or the file is damaged: %w", err)
	}
	raw, err := io.ReadAll(io.LimitReader(dec, maxKeyBundle))
	if err != nil {
		return nil, fmt.Errorf("the file is damaged: %w", err)
	}
	var b keyBundle
	if err := json.Unmarshal(raw, &b); err != nil || b.Format != keyBundleFormat {
		return nil, fmt.Errorf("not the keys of a master, or of another version of Kontiner (format %q, want %q)", b.Format, keyBundleFormat)
	}
	authority, err := b.Cluster.load("the cluster CA")
	if err != nil {
		return nil, err
	}
	members, err := b.Etcd.load("the CA of the etcd members")
	if err != nil {
		return nil, err
	}
	if len(b.Secrets) != 32 {
		return nil, errors.New("the key of the Secrets is not valid")
	}
	if got := ca.Fingerprint(authority.Cert); !strings.EqualFold(strings.TrimPrefix(got, "sha256:"), strings.TrimPrefix(strings.TrimSpace(wantCA), "sha256:")) {
		return nil, fmt.Errorf("these are the keys of another cluster: its CA is %s, not %s", got, wantCA)
	}
	if old, err := os.ReadFile(secretsKeyPath(dataDir)); err == nil && !bytes.Equal(old, b.Secrets) {
		return nil, fresh(dataDir)
	}
	if err := errors.Join(writeAtomic(importedPath(dataDir), nil, 0o600), writeAtomic(secretsKeyPath(dataDir), b.Secrets, 0o600)); err != nil {
		return nil, err
	}
	// The directory comes last and at once: with it, this is a master.
	tmp := pkiDir(dataDir) + ".import"
	if err := os.RemoveAll(tmp); err != nil {
		return nil, err
	}
	if err := errors.Join(authority.SaveTo(tmp), members.SaveTo(filepath.Join(tmp, "etcd"))); err != nil {
		return nil, err
	}
	if err := os.Rename(tmp, pkiDir(dataDir)); err != nil {
		return nil, err
	}
	return authority, os.Remove(importKeyPath(dataDir))
}
