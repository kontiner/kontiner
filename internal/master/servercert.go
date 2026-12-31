package master

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"net"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/savana-id/kontiner/internal/ca"
)

// APIServerCert returns the API server certificate and key for the given
// hostnames and IPs, issuing a new one when none exists, when it does not
// cover every requested name, or when it is past ca.RenewAfter of its
// lifetime. A running server calls it again now and then to renew its
// certificate (api.RenewingTLSConfig).
func (m *Master) APIServerCert(hosts []string, now time.Time) (certPEM, keyPEM []byte, issued bool, err error) {
	return m.serverCert("api", hosts, now)
}

// PublicServerCert is APIServerCert for the public listener: a separate
// certificate (pki/api-public.crt) naming only the public IPs, of this master
// and of others, so the
// private names of the master are not published.
func (m *Master) PublicServerCert(publicIP net.IP, others []string, now time.Time) (certPEM, keyPEM []byte, issued bool, err error) {
	if publicIP == nil {
		return nil, nil, false, errors.New("master: the public listener needs the master's public IP")
	}
	return m.serverCert("api-public", append([]string{publicIP.String()}, others...), now)
}

func (m *Master) serverCert(base string, hosts []string, now time.Time) (certPEM, keyPEM []byte, issued bool, err error) {
	if len(hosts) == 0 {
		return nil, nil, false, errors.New("master: at least one API hostname or IP is required")
	}
	dir := pkiDir(m.DataDir)
	certPath, keyPath := filepath.Join(dir, base+".crt"), filepath.Join(dir, base+".key")
	certPEM, cerr := os.ReadFile(certPath)
	keyPEM, kerr := os.ReadFile(keyPath)
	if cerr == nil && kerr == nil && certUsable(m.CA, certPEM, keyPEM, hosts, now) {
		return certPEM, keyPEM, false, nil
	}
	dns, ips := splitHosts(hosts)
	certPEM, keyPEM, err = m.CA.IssueServerAt(hosts[0], dns, ips, now)
	if err != nil {
		return nil, nil, false, err
	}
	if err := writeAtomic(keyPath, keyPEM, 0o600); err != nil {
		return nil, nil, false, err
	}
	if err := writeAtomic(certPath, certPEM, 0o644); err != nil {
		return nil, nil, false, err
	}
	return certPEM, keyPEM, true, nil
}

func splitHosts(hosts []string) (dns []string, ips []net.IP) {
	for _, h := range hosts {
		if ip := net.ParseIP(h); ip != nil {
			ips = append(ips, ip)
		} else {
			dns = append(dns, h)
		}
	}
	return dns, ips
}

// certUsable reports whether the certificate is of authority, names all hosts,
// and is not due for renewal.
func certUsable(authority *ca.CA, certPEM, keyPEM []byte, hosts []string, now time.Time) bool {
	if _, err := tls.X509KeyPair(certPEM, keyPEM); err != nil {
		return false
	}
	due, _, err := ca.NeedsRenewal(certPEM, now)
	if err != nil || due {
		return false
	}
	b, _ := pem.Decode(certPEM)
	cert, err := x509.ParseCertificate(b.Bytes)
	if err != nil {
		return false
	}
	pool := x509.NewCertPool()
	pool.AddCert(authority.Cert)
	if _, err := cert.Verify(x509.VerifyOptions{Roots: pool, CurrentTime: now}); err != nil {
		return false
	}
	for _, h := range hosts {
		if ip := net.ParseIP(h); ip != nil {
			if !slices.ContainsFunc(cert.IPAddresses, ip.Equal) {
				return false
			}
		} else if !slices.Contains(cert.DNSNames, h) {
			return false
		}
	}
	return true
}

func writeAtomic(path string, data []byte, mode os.FileMode) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Chmod(tmp.Name(), mode); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}
