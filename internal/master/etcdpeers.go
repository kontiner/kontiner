package master

import (
	"context"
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

// EtcdPeers makes this master's embedded etcd a member of a cluster.
type EtcdPeers struct {
	Name    string            // of this master
	Listen  string            // host:port
	Members map[string]string // name -> host:port, with this one
	// Existing: join a cluster that runs, with the CA of its members in place
	// already. Otherwise a missing CA is made.
	Existing bool
}

func etcdPKIDir(dataDir string) string { return filepath.Join(pkiDir(dataDir), "etcd") }

// prepare sees to this member's certificate.
func (p *EtcdPeers) prepare(dataDir string, now time.Time) (*store.PeerOptions, error) {
	dir := etcdPKIDir(dataDir)
	authority, existed, err := ca.LoadFrom(dir)
	if err != nil {
		return nil, fmt.Errorf("the CA of the etcd members: %w", err)
	}
	if !existed {
		if p.Existing {
			return nil, fmt.Errorf("no CA of the etcd members in %s: copy it from another master (a new one would not be trusted there)", dir)
		}
		if authority, err = ca.Generate(etcdCACommonName); err != nil {
			return nil, err
		}
		if err := authority.SaveTo(dir); err != nil {
			return nil, err
		}
	}
	o := &store.PeerOptions{Name: p.Name, Listen: p.Listen, Members: p.Members, Existing: p.Existing,
		CertFile: filepath.Join(dir, "peer.pem"), CAFile: filepath.Join(dir, "ca.crt")}
	host, _, err := net.SplitHostPort(p.Members[p.Name])
	if err != nil {
		return nil, fmt.Errorf("etcd member %q: its address must be host:port: %w", p.Name, err)
	}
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
