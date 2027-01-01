package master

import (
	"cmp"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"time"

	"github.com/savana-id/kontiner/internal/ca"
	"github.com/savana-id/kontiner/internal/store"
	"github.com/savana-id/kontiner/sdk"
)

// PortalBox is the Box kt setup portal installs. PortalIdentitySecret is its
// Secret with the operator identity PortalIdentity, as ca.crt, client.crt, and
// client.key.
const (
	PortalBox            = "portal"
	PortalIdentitySecret = "identity"
	PortalIdentity       = "portal"
)

// CargoBox is the Box kt setup cargo installs. CargoIdentitySecret is its Secret
// with the platform identity CargoIdentity, as ca.crt, tls.crt, and tls.key.
const (
	CargoBox            = "plugin-kontiner-cargo"
	CargoIdentitySecret = "kontiner"
	CargoIdentity       = "cargo"
)

// boxIdentity is a client identity that the master keeps in a Secret of a
// system Box. certKey and keyKey are its keys there, next to ca.crt.
type boxIdentity struct{ box, secret, name, role, certKey, keyKey string }

var (
	portalIdentity = boxIdentity{PortalBox, PortalIdentitySecret, PortalIdentity, ca.RoleOperator, "client.crt", "client.key"}
	cargoIdentity  = boxIdentity{CargoBox, CargoIdentitySecret, CargoIdentity, ca.RolePlatform, "tls.crt", "tls.key"}
)

// identityRenewBefore: an identity closer to expiry than this is replaced.
const identityRenewBefore = 60 * 24 * time.Hour

// EnsurePortalIdentity is ensureIdentity for the portal.
func (m *Master) EnsurePortalIdentity(now time.Time) (notAfter time.Time, issued bool, err error) {
	return m.ensureIdentity(portalIdentity, now)
}

// EnsureCargoIdentity is ensureIdentity for Kontiner Cargo.
func (m *Master) EnsureCargoIdentity(now time.Time) (notAfter time.Time, issued bool, err error) {
	return m.ensureIdentity(cargoIdentity, now)
}

// ensureIdentity makes sure that the Secret has a certificate that works for at
// least identityRenewBefore, and returns when it expires and whether it is new.
// The key never leaves the master, except to the Box. The caller rolls the Box
// out. The replaced certificate stays valid until it expires, so that the Box
// works until then.
func (m *Master) ensureIdentity(id boxIdentity, now time.Time) (notAfter time.Time, issued bool, err error) {
	values, err := m.SecretValues(id.box, id.secret)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return time.Time{}, false, err
	}
	if cert := parseCert(values[id.certKey]); cert != nil && len(values[id.keyKey]) > 0 {
		ok, err := m.identityWorks(id, cert, values["ca.crt"], now)
		if err != nil {
			return time.Time{}, false, err
		}
		if ok {
			return cert.NotAfter, false, nil
		}
	}
	cert, key, err := m.CA.IssueClientFor(id.name, id.role, ca.MaxClientValidity)
	if err != nil {
		return time.Time{}, false, err
	}
	// A certificate of the second in which the name was revoked is revoked too.
	if revoked, _, err := m.Revoked(parseCert(cert), now); err != nil || revoked {
		return time.Time{}, false, cmp.Or(err, fmt.Errorf("the identity %s was revoked just now: run this again in a few seconds", id.name))
	}
	if _, err := m.PutSecret(id.box, id.secret, "", sdk.SecretUpdate{Values: map[string][]byte{
		"ca.crt": m.CA.CertPEM(), id.certKey: cert, id.keyKey: key}}); err != nil {
		return time.Time{}, false, err
	}
	return parseCert(cert).NotAfter, true, nil
}

func (m *Master) identityWorks(id boxIdentity, cert *x509.Certificate, root []byte, now time.Time) (bool, error) {
	if string(root) != string(m.CA.CertPEM()) || cert.CheckSignatureFrom(m.CA.Cert) != nil ||
		cert.Subject.CommonName != id.name || ca.RoleOf(cert) != id.role ||
		cert.NotAfter.Sub(now) <= identityRenewBefore {
		return false, nil
	}
	revoked, _, err := m.Revoked(cert, now)
	return !revoked, err
}

func parseCert(raw []byte) *x509.Certificate {
	b, _ := pem.Decode(raw)
	if b == nil {
		return nil
	}
	c, err := x509.ParseCertificate(b.Bytes)
	if err != nil {
		return nil
	}
	return c
}
