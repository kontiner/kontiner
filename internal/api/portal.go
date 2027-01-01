package api

import (
	"net/http"
	"time"
)

// PortalIdentity says which certificate Kontiner Portal has. The certificate
// and its key are only in the portal's Secret.
type BoxIdentity struct {
	NotAfter time.Time `json:"notAfter"`
	// Issued: it is new, so the Box must be applied again.
	Issued bool `json:"issued"`
}

// portalIdentity issues the portal's operator identity into its Secret, unless
// the one there still works for 60 days (operator only).
func (s *Server) portalIdentity(w http.ResponseWriter, _ *http.Request) {
	notAfter, issued, err := s.M.EnsurePortalIdentity(s.now())
	if err != nil {
		fromError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, BoxIdentity{NotAfter: notAfter, Issued: issued})
}

// cargoIdentity is the same for Kontiner Cargo, with a platform identity.
func (s *Server) cargoIdentity(w http.ResponseWriter, _ *http.Request) {
	notAfter, issued, err := s.M.EnsureCargoIdentity(s.now())
	if err != nil {
		fromError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, BoxIdentity{NotAfter: notAfter, Issued: issued})
}
