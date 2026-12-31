package master

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"time"
)

const wildcardRef = "platform-wildcard"

// The key belongs to the ingress controller. Never copy it into an
// application Secret, where a tenant could mount it in a workload.
func (m *Master) wildcardPair(host string) (TLSPair, error) {
	v, err := m.SecretValues(IngressBox, wildcardRef)
	if err != nil {
		return TLSPair{}, err
	}
	pair, err := tls.X509KeyPair(v[TLSCertKey], v[TLSKeyKey])
	if err != nil {
		return TLSPair{}, err
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		return TLSPair{}, err
	}
	now := time.Now()
	if now.Before(leaf.NotBefore) || !now.Before(leaf.NotAfter) {
		return TLSPair{}, fmt.Errorf("platform certificate outside validity period")
	}
	if err := leaf.VerifyHostname(host); err != nil {
		return TLSPair{}, err
	}
	return TLSPair{Host: host, Cert: v[TLSCertKey], Key: v[TLSKeyKey]}, nil
}
