package api

import (
	"errors"
	"net/http"

	"github.com/savana-id/kontiner/internal/master"
)

// getBoxLimits serves GET /api/v1/boxes/{name}/limits. A Box that was never
// applied can have limits too, so this is never 404.
func (s *Server) getBoxLimits(w http.ResponseWriter, r *http.Request, id Identity) {
	box := r.PathValue("name")
	if !id.MayUseBox(box) {
		forbiddenBox(w, id, box)
		return
	}
	st, err := s.M.GetBoxLimits(box)
	if err != nil {
		fromError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, st)
}

// setBoxLimits serves PATCH /api/v1/boxes/{name}/limits (operators only). A
// field that is absent stays as it is, and "" removes that limit.
func (s *Server) setBoxLimits(w http.ResponseWriter, r *http.Request, id Identity) {
	var ch master.BoxLimitsChange
	if !decode(w, r, &ch) {
		return
	}
	st, err := s.M.SetBoxLimits(r.PathValue("name"), ch, id.Caller(), s.now())
	switch {
	case errors.Is(err, master.ErrInvalidLimit):
		writeErr(w, http.StatusBadRequest, CodeInvalid, err.Error())
	case errors.Is(err, master.ErrMeasuring):
		w.Header().Set("Retry-After", "2")
		writeErr(w, http.StatusServiceUnavailable, CodeMeasuring, err.Error())
	case errors.Is(err, master.ErrBoxLimit), errors.Is(err, master.ErrNotMeasured):
		writeErr(w, http.StatusConflict, CodeConflict, err.Error())
	case err != nil:
		fromError(w, err)
	default:
		writeJSON(w, http.StatusOK, st)
	}
}
