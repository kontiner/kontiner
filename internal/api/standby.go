package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/savana-id/kontiner/internal/ca"
	"github.com/savana-id/kontiner/internal/master"
	"github.com/savana-id/kontiner/internal/store"
	"github.com/savana-id/kontiner/internal/volume"
)

// The copies of volumes to their standby nodes go through the master, as moves
// do (see migrate.go). The standby worker waits at the master and says which
// copies it has. The active worker asks for that, takes a snapshot, and sends.
// The standby worker then says how it went, and only that is recorded and
// passed on to the active worker.

const (
	// standbyWait is how long the standby worker waits before it asks again.
	standbyWait = 50 * time.Second
	// standbyMeet is how long the active worker waits for the other.
	standbyMeet = 10 * time.Second
	// standbyStall ends a copy that makes no progress.
	standbyStall = 5 * time.Minute

	// StandbyCopyHeader names the copy that a stream holds, as JSON.
	StandbyCopyHeader = "Kontiner-Standby-Copy"
)

// StandbyPeer is what the standby node of a volume has of it.
type StandbyPeer struct {
	Copies []volume.StandbyCopy `json:"copies"`
}

// StandbyResult is how a copy ended on the standby node.
type StandbyResult struct {
	Copy string `json:"copy"`
	// Promotion: this is about making the volume from the copy, which failed.
	Promotion bool   `json:"promotion,omitempty"`
	Error     string `json:"error,omitempty"`
}

// StandbyLeftRequest names the volumes that a worker has copies of without a
// task, and StandbyLeft those that it may delete the copies of.
type StandbyLeftRequest struct {
	ControlPlaneEpoch int64    `json:"controlPlaneEpoch"`
	Volumes           []string `json:"volumes"`
}

type StandbyLeft struct {
	Drop []string `json:"drop"`
}

func (s *Server) standbyRoutes(mux *router) {
	mux.HandleFunc("GET /api/v1/nodes/{name}/standby/{volume}/peer", s.requireID(s.standbyPeer, ca.RoleWorker))
	mux.HandleFunc("GET /api/v1/nodes/{name}/standby/{volume}/data", s.requireID(s.receiveStandby, ca.RoleWorker))
	mux.HandleFunc("POST /api/v1/nodes/{name}/standby/{volume}/data", s.requireID(s.sendStandby, ca.RoleWorker))
	mux.HandleFunc("POST /api/v1/nodes/{name}/standby/{volume}/result", s.requireID(s.standbyResult, ca.RoleWorker))
	mux.HandleFunc("POST /api/v1/nodes/{name}/standby-left", s.requireID(s.standbyLeft, ca.RoleWorker))
}

type standbyRelay struct {
	mu      sync.Mutex
	waiting map[string]*standbySeat     // by volume
	running map[string]*standbyTransfer // by volume, until its result
}

// standbySeat is a standby worker that waits for a copy.
type standbySeat struct {
	node   string
	copies []volume.StandbyCopy
	offer  chan *standbyTransfer // takes one
}

type standbyTransfer struct {
	copy   volume.StandbyCopy
	node   string // that receives it
	r      *io.PipeReader
	w      *io.PipeWriter
	result chan error // takes one
}

// end says how the transfer ended; only the first says so.
func (t *standbyTransfer) end(err error) {
	select {
	case t.result <- err:
	default:
	}
}

func (l *standbyRelay) wait(vol string, seat *standbySeat) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.waiting == nil {
		l.waiting, l.running = map[string]*standbySeat{}, map[string]*standbyTransfer{}
	}
	// The worker does one copy of a volume at a time, so the one before is over.
	if t := l.running[vol]; t != nil && t.node == seat.node {
		t.end(errors.New("the standby worker gave the copy up"))
	}
	l.waiting[vol] = seat
}

// leave gives the seat up. It returns the transfer that came first, if any.
func (l *standbyRelay) leave(vol string, seat *standbySeat) *standbyTransfer {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.waiting[vol] == seat {
		delete(l.waiting, vol)
	}
	select {
	case t := <-seat.offer:
		return t
	default:
		return nil
	}
}

func (l *standbyRelay) seat(vol, node string) *standbySeat {
	l.mu.Lock()
	defer l.mu.Unlock()
	if s := l.waiting[vol]; s != nil && s.node == node {
		return s
	}
	return nil
}

// offer gives t to the worker that waits, if one does.
func (l *standbyRelay) offer(vol string, t *standbyTransfer) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	s := l.waiting[vol]
	if s == nil || s.node != t.node {
		return false
	}
	delete(l.waiting, vol)
	l.running[vol] = t
	s.offer <- t
	return true
}

func (l *standbyRelay) finish(vol string, t *standbyTransfer) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.running[vol] == t {
		delete(l.running, vol)
	}
}

// standbyRole checks that the worker has this role for the volume now, and
// returns the standby node.
func (s *Server) standbyRole(w http.ResponseWriter, r *http.Request, id Identity, role string) (vol, to string, ok bool) {
	if _, ok := s.ownUnfencedNode(w, r, id); !ok {
		return "", "", false
	}
	vol = r.PathValue("volume")
	to, err := s.M.StandbyRole(id.Name, vol, role, s.now())
	if err == nil && to == "" {
		err = fmt.Errorf("this worker does not %s copies of volume %s now: %w", role, vol, store.ErrNotFound)
	}
	if err != nil {
		fromError(w, err)
		return "", "", false
	}
	return vol, to, true
}

// meetStandby waits a moment for the standby worker, which asks again and
// again.
func meetStandby(r *http.Request, met func() bool) bool {
	for end := time.Now().Add(standbyMeet); ; {
		if met() {
			return true
		}
		if time.Now().After(end) {
			return false
		}
		select {
		case <-r.Context().Done():
			return false
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (s *Server) standbyPeer(w http.ResponseWriter, r *http.Request, id Identity) {
	vol, to, ok := s.standbyRole(w, r, id, master.StandbySend)
	if !ok {
		return
	}
	var seat *standbySeat
	if !meetStandby(r, func() bool { seat = s.standbys.seat(vol, to); return seat != nil }) {
		s.standbyMissing(w, vol, to)
		return
	}
	writeJSON(w, http.StatusOK, StandbyPeer{Copies: seat.copies})
}

func (s *Server) standbyMissing(w http.ResponseWriter, vol, to string) {
	err := errors.New("the worker on " + to + " is not ready to receive a copy")
	_ = s.M.RecordStandby(vol, to, volume.StandbyCopy{}, 0, err, s.now())
	writeErr(w, http.StatusConflict, CodeConflict, err.Error())
}

func (s *Server) receiveStandby(w http.ResponseWriter, r *http.Request, id Identity) {
	vol, _, ok := s.standbyRole(w, r, id, master.StandbyReceive)
	if !ok {
		return
	}
	seat := &standbySeat{node: id.Name, offer: make(chan *standbyTransfer, 1)}
	if err := json.Unmarshal([]byte(r.URL.Query().Get("copies")), &seat.copies); err != nil {
		writeErr(w, http.StatusBadRequest, CodeInvalid, "copies must be a JSON list")
		return
	}
	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Time{})
	s.standbys.wait(vol, seat)
	var t *standbyTransfer
	timer := time.NewTimer(standbyWait)
	defer timer.Stop()
	select {
	case t = <-seat.offer:
	case <-timer.C:
		t = s.standbys.leave(vol, seat)
	case <-r.Context().Done():
		if t = s.standbys.leave(vol, seat); t != nil {
			_ = t.r.CloseWithError(errors.New("the standby worker left"))
		}
		return
	}
	if t == nil {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	raw, _ := json.Marshal(t.copy)
	w.Header().Set(StandbyCopyHeader, url.QueryEscape(string(raw)))
	w.Header().Set("Content-Type", "application/octet-stream")
	w.WriteHeader(http.StatusOK)
	_ = rc.Flush()
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		select {
		case <-r.Context().Done():
			_ = t.r.CloseWithError(errors.New("the standby worker left"))
		case <-stop:
		}
	}()
	_, err := io.CopyBuffer(w, t.r, make([]byte, 256<<10))
	if err == nil {
		err = rc.Flush()
	}
	if err != nil {
		_ = t.r.CloseWithError(errors.New("the standby worker left"))
		// Ending normally would pass off a part as the whole.
		panic(http.ErrAbortHandler)
	}
}

func (s *Server) sendStandby(w http.ResponseWriter, r *http.Request, id Identity) {
	vol, to, ok := s.standbyRole(w, r, id, master.StandbySend)
	if !ok {
		return
	}
	t := &standbyTransfer{node: to, result: make(chan error, 1)}
	raw, err := url.QueryUnescape(r.Header.Get(StandbyCopyHeader))
	if err == nil {
		err = json.Unmarshal([]byte(raw), &t.copy)
	}
	if err != nil || t.copy.Name == "" {
		writeErr(w, http.StatusBadRequest, CodeInvalid, "the header "+StandbyCopyHeader+" must name the copy")
		return
	}
	t.r, t.w = io.Pipe()
	rc := streaming(w)
	if !meetStandby(r, func() bool { return s.standbys.offer(vol, t) }) {
		_ = rc.SetReadDeadline(time.Now())
		s.standbyMissing(w, vol, to)
		return
	}
	defer s.standbys.finish(vol, t)
	stall := time.AfterFunc(standbyStall, func() {
		_ = t.r.CloseWithError(errors.New("the copy made no progress"))
		_ = rc.SetReadDeadline(time.Now())
	})
	defer stall.Stop()
	n, err := io.CopyBuffer(progressWriter{t.w, func() { stall.Reset(standbyStall) }}, struct{ io.Reader }{r.Body}, make([]byte, 256<<10))
	_ = t.w.CloseWithError(err) // nil: the end of the copy
	// What the standby worker says is better than how its stream ended here.
	wait := standbyStall
	if err != nil {
		wait = 5 * time.Second
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case res := <-t.result:
		if res != nil {
			err = res
		} else if err != nil {
			err = fmt.Errorf("the copy was cut: %w", err)
		}
	case <-timer.C:
		if err == nil {
			err = errors.New("the standby worker did not say how the copy ended")
		}
	case <-r.Context().Done():
		if err == nil {
			err = r.Context().Err()
		}
	}
	if rerr := s.M.RecordStandby(vol, to, t.copy, n, err, s.now()); rerr != nil && err == nil {
		err = rerr
	}
	if err != nil {
		_ = rc.SetReadDeadline(time.Now()) // do not read the rest
		writeErr(w, http.StatusBadGateway, CodeInternal, err.Error())
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

type progressWriter struct {
	w    io.Writer
	step func()
}

func (p progressWriter) Write(b []byte) (int, error) {
	n, err := p.w.Write(b)
	p.step()
	return n, err
}

func (s *Server) standbyResult(w http.ResponseWriter, r *http.Request, id Identity) {
	if _, ok := s.ownUnfencedNode(w, r, id); !ok {
		return
	}
	var req StandbyResult
	if !decode(w, r, &req) {
		return
	}
	vol := r.PathValue("volume")
	if req.Promotion {
		if err := s.M.RecordPromotion(vol, id.Name, req.Error); err != nil {
			fromError(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
		return
	}
	s.standbys.mu.Lock()
	t := s.standbys.running[vol]
	s.standbys.mu.Unlock()
	if t == nil || t.node != id.Name || t.copy.Name != req.Copy {
		writeErr(w, http.StatusNotFound, CodeNotFound, "no such copy is under way")
		return
	}
	if req.Error != "" {
		t.end(errors.New(id.Name + ": " + req.Error))
	} else {
		t.end(nil)
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) standbyLeft(w http.ResponseWriter, r *http.Request, id Identity) {
	if _, ok := s.ownUnfencedNode(w, r, id); !ok {
		return
	}
	var req StandbyLeftRequest
	if !decode(w, r, &req) || !s.currentEpoch(w, req.ControlPlaneEpoch) {
		return
	}
	if len(req.Volumes) > MaxVolumeStateNames {
		writeErr(w, http.StatusBadRequest, CodeInvalid, fmt.Sprintf("at most %d volume names", MaxVolumeStateNames))
		return
	}
	drop, err := s.M.StandbyDrop(id.Name, req.Volumes, s.now())
	if err != nil {
		fromError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, StandbyLeft{Drop: drop})
}
