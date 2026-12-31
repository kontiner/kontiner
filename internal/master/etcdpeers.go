package master

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/savana-id/kontiner/internal/ca"
	"github.com/savana-id/kontiner/internal/store"
)

// The members of an etcd cluster of masters know each other by certificates of
// a CA of their own (pki/etcd), not of the cluster CA: that one also signs
// workers, operators, and CI, and a member can change the whole state, past the
// API. Each master has the key of this CA, as it has that of the cluster CA, and
// issues its own certificate.

const (
	etcdCACommonName = "kontiner-etcd-ca"
	peerCertCheck    = time.Hour
)

// EtcdPeers lets the embedded etcds of several masters form a cluster. See
// store.PeerOptions.
type EtcdPeers struct {
	Name    string // of this master
	Address string // host:port at which the others reach its etcd
	Join    map[string]string
}

func etcdPKIDir(dataDir string) string { return filepath.Join(pkiDir(dataDir), "etcd") }

// peerCertPath is there once this etcd has had an address for others.
func peerCertPath(dataDir string) string { return filepath.Join(etcdPKIDir(dataDir), "peer.pem") }

// alone refuses to open an etcd without its peers that may have some: it would
// wait for them for minutes.
func alone(dataDir string) error {
	if _, err := os.Stat(peerCertPath(dataDir)); err != nil {
		return nil
	}
	return errors.New("this master is one of several, or can be: kt master serve needs its --etcd-name and --etcd-address, and other commands need it to run. " +
		"If the others are gone for good, see kt master member reset")
}

// ResetMembers makes this stopped master the only one, with the state that it
// has. The others must be gone for good, or stopped and set up anew: those that
// still run would go on as another cluster.
func ResetMembers(dataDir string) error {
	if err := asOwner(dataDir); err != nil {
		return err
	}
	if _, err := os.Stat(etcdDir(dataDir)); err != nil {
		return err
	}
	if err := store.ResetMembers(etcdDir(dataDir)); err != nil {
		return err
	}
	if err := os.Remove(peerCertPath(dataDir)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// prepare sees to this member's certificate.
func (p *EtcdPeers) prepare(dataDir string, now time.Time) (*store.PeerOptions, error) {
	if err := store.CheckMember(p.Name, p.Address); err != nil {
		return nil, err
	}
	dir := etcdPKIDir(dataDir)
	authority, existed, err := ca.LoadFrom(dir)
	if err != nil {
		return nil, fmt.Errorf("the CA of the etcd members: %w", err)
	}
	if !existed {
		if len(p.Join) > 0 {
			return nil, fmt.Errorf("no CA of the etcd members in %s: this master needs the keys of the others (kt master keys)", dir)
		}
		if authority, err = ca.Generate(etcdCACommonName); err != nil {
			return nil, err
		}
		if err := authority.SaveTo(dir); err != nil {
			return nil, err
		}
	}
	o := &store.PeerOptions{Name: p.Name, Address: p.Address, Join: p.Join,
		CertFile: peerCertPath(dataDir), CAFile: filepath.Join(dir, "ca.crt")}
	host, _, _ := net.SplitHostPort(p.Address)
	if raw, err := os.ReadFile(o.CertFile); err == nil && certUsable(authority, raw, raw, []string{host}, now) {
		return o, nil
	}
	dns, ips := splitHosts([]string{host})
	certPEM, keyPEM, err := authority.IssuePeerAt(p.Name, dns, ips, now)
	if err != nil {
		return nil, err
	}
	return o, writeAtomic(o.CertFile, append(certPEM, keyPEM...), 0o600)
}

// keep renews the certificate until ctx ends. etcd takes a new one at its next
// connection.
func (p *EtcdPeers) keep(ctx context.Context, dataDir string) {
	t := time.NewTicker(peerCertCheck)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			if _, err := p.prepare(dataDir, now); err != nil {
				log.Printf("etcd: renew the certificate of member %s: %v", p.Name, err)
			}
		}
	}
}
