package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/savana-id/kontiner/internal/api"
	"github.com/savana-id/kontiner/internal/master"
	"github.com/savana-id/kontiner/internal/volume"
)

// StandbyAPI is the part of the master API that standby copies need.
type StandbyAPI interface {
	// StandbyPeer returns the copies that the standby node has.
	StandbyPeer(ctx context.Context, name string) ([]volume.StandbyCopy, error)
	// SendStandby returns nil once the standby node has the copy.
	SendStandby(ctx context.Context, name string, c volume.StandbyCopy, r io.Reader) error
	// AwaitStandby waits for a copy. It returns no stream when none came. A
	// stream that was cut ends with an error, not with io.EOF.
	AwaitStandby(ctx context.Context, name string, have []volume.StandbyCopy) (volume.StandbyCopy, io.ReadCloser, error)
	StandbyResult(ctx context.Context, name string, r api.StandbyResult) error
	StandbyLeft(ctx context.Context, r api.StandbyLeftRequest) (api.StandbyLeft, error)
}

const (
	// standbyMaxRetry is the longest wait after copies that failed.
	standbyMaxRetry = 5 * time.Minute
	// standbyLeftEvery is the time between two looks for copies that no task
	// needs.
	standbyLeftEvery = time.Minute
	// standbySends is how many volumes are sent at the same time.
	standbySends = 2
)

// Standby copies volumes to their standby nodes, and receives such copies, as
// the master lists them (master.StandbyTask). A nil Standby does nothing.
type Standby struct {
	Store  volume.Store
	Snap   volume.Snapshotter
	Stream volume.BtrfsStream
	Node   string
	API    StandbyAPI
	Log    io.Writer

	mu     sync.Mutex
	jobs   map[string]*standbyJob // by volume
	sends  chan struct{}
	looked time.Time
}

type standbyJob struct {
	task master.StandbyTask
	stop context.CancelFunc
}

func (s *Standby) logf(format string, args ...any) {
	if s.Log != nil {
		fmt.Fprintf(s.Log, "worker: standby: "+format+"\n", args...)
	}
}

// Update starts the listed tasks and stops the others. A volume's next task
// starts once the one before has stopped. inStep means that the master's
// records are not older than the volumes, so that copies may be deleted.
func (s *Standby) Update(ctx context.Context, epoch int64, tasks []master.StandbyTask, inStep bool) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.jobs == nil {
		s.jobs, s.sends = map[string]*standbyJob{}, make(chan struct{}, standbySends)
	}
	listed := map[string]master.StandbyTask{}
	for _, t := range tasks {
		listed[t.Volume] = t
	}
	for v, j := range s.jobs {
		if t, ok := listed[v]; !ok || t != j.task {
			j.stop()
		}
	}
	for v, t := range listed {
		if s.jobs[v] != nil {
			continue
		}
		jctx, cancel := context.WithCancel(ctx)
		s.jobs[v] = &standbyJob{task: t, stop: cancel}
		go func() {
			switch t.Role {
			case master.StandbySend:
				s.send(jctx, t)
			case master.StandbyReceive:
				s.receive(jctx, t)
			case master.StandbyPromote:
				s.promote(jctx, t)
			}
			cancel()
			s.mu.Lock()
			defer s.mu.Unlock()
			delete(s.jobs, v)
		}()
	}
	if inStep && time.Since(s.looked) >= standbyLeftEvery {
		s.looked = time.Now()
		s.dropLeft(ctx, epoch, listed)
	}
}

// dropLeft deletes the copies that no task needs, if the master agrees (s.mu
// held).
func (s *Standby) dropLeft(ctx context.Context, epoch int64, listed map[string]master.StandbyTask) {
	names, err := s.Store.StandbyVolumes()
	if err != nil {
		s.logf("%v", err)
		return
	}
	req := api.StandbyLeftRequest{ControlPlaneEpoch: epoch}
	for _, v := range names {
		if _, ok := listed[v]; !ok && s.jobs[v] == nil && len(req.Volumes) < api.MaxVolumeStateNames {
			req.Volumes = append(req.Volumes, v)
		}
	}
	if len(req.Volumes) == 0 {
		return
	}
	res, err := s.API.StandbyLeft(ctx, req)
	if err != nil {
		return // asked again in a minute
	}
	for _, v := range res.Drop {
		if err := s.Store.DropStandby(ctx, v); err != nil {
			s.logf("%s: remove the old copy: %v", v, err)
			continue
		}
		s.logf("%s: removed the old copy, which is no longer needed", v)
	}
}

// pause waits, and reports whether to go on.
func pause(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func (s *Standby) send(ctx context.Context, t master.StandbyTask) {
	every := time.Duration(max(t.EverySeconds, 1)) * time.Second
	fails, last := 0, "\x00"
	for {
		start := time.Now()
		full, err := s.sendOnce(ctx, t.Volume)
		if ctx.Err() != nil {
			return
		}
		msg, wait := "", every
		if err != nil {
			fails++
			msg, wait = err.Error(), min(every<<min(fails-1, 10), standbyMaxRetry)
		} else {
			fails = 0
		}
		switch { // log changes, not every copy
		case err != nil && msg != last:
			s.logf("%s: %s", t.Volume, msg)
		case err == nil && full:
			s.logf("%s: the whole volume was copied in %s; from now on only changes", t.Volume, time.Since(start).Round(time.Millisecond))
		case err == nil && msg != last:
			s.logf("%s: the copy is up to date", t.Volume)
		}
		last = msg
		if !pause(ctx, wait-time.Since(start)) {
			return
		}
	}
}

func (s *Standby) sendOnce(ctx context.Context, name string) (full bool, err error) {
	select {
	case s.sends <- struct{}{}:
		defer func() { <-s.sends }()
	case <-ctx.Done():
		return false, ctx.Err()
	}
	there, err := s.API.StandbyPeer(ctx, name)
	if err != nil {
		return false, err
	}
	_, full, err = s.Store.SendStandby(ctx, s.Snap, s.Stream, name, there, func(ctx context.Context, r io.Reader, c volume.StandbyCopy) error {
		return s.API.SendStandby(ctx, name, c, r)
	})
	return full, err
}

func (s *Standby) receive(ctx context.Context, t master.StandbyTask) {
	last := ""
	for ctx.Err() == nil {
		err := s.receiveOnce(ctx, t.Volume)
		if ctx.Err() != nil {
			return
		}
		if err == nil {
			last = ""
			continue
		}
		if err.Error() != last {
			last = err.Error()
			s.logf("%s: %s", t.Volume, last)
		}
		if !pause(ctx, 2*time.Second) {
			return
		}
	}
}

// promote makes the volume from the copy here. The next status report names the
// volume, and then the master lists the task no more.
func (s *Standby) promote(ctx context.Context, t master.StandbyTask) {
	for last := ""; ctx.Err() == nil; {
		cl, ok := s.Snap.(volume.Cloner)
		err := errors.New("this worker makes no snapshots")
		if ok {
			var c volume.StandbyCopy
			if c, err = s.Store.PromoteStandby(ctx, cl, t.Volume, s.Node, t.Generation); err == nil {
				if c.Name != "" {
					s.logf("%s: this is the volume now, as it was at %s", t.Volume, c.TakenAt.Format(time.RFC3339))
				}
				return
			}
		}
		if err.Error() != last && ctx.Err() == nil {
			last = err.Error()
			s.logf("%s: make the volume from the copy: %s", t.Volume, last)
			_ = s.API.StandbyResult(ctx, t.Volume, api.StandbyResult{Promotion: true, Error: last})
		}
		if !pause(ctx, 5*time.Second) {
			return
		}
	}
}

func (s *Standby) receiveOnce(ctx context.Context, name string) error {
	have, err := s.Store.StandbyCopies(name)
	if err != nil {
		return err
	}
	c, body, err := s.API.AwaitStandby(ctx, name, have)
	if err != nil || body == nil {
		return err
	}
	defer body.Close()
	err = s.Store.ReceiveStandby(ctx, s.Stream, name, c, body)
	res := api.StandbyResult{Copy: c.Name}
	if err != nil {
		res.Error = err.Error()
	}
	return errors.Join(err, s.API.StandbyResult(ctx, name, res))
}

func (m *Master) standbyURL(name, suffix string) string {
	return m.nodeURL("/standby/" + url.PathEscape(name) + suffix)
}

// StandbyPeer asks what the standby node has of a volume.
func (m *Master) StandbyPeer(ctx context.Context, name string) ([]volume.StandbyCopy, error) {
	var p api.StandbyPeer
	err := call(ctx, m.HTTP, http.MethodGet, m.standbyURL(name, "/peer"), nil, &p)
	return p.Copies, err
}

// SendStandby streams a copy to the standby node.
func (m *Master) SendStandby(ctx context.Context, name string, c volume.StandbyCopy, r io.Reader) error {
	raw, err := json.Marshal(c)
	if err != nil {
		return err
	}
	resp, err := m.stream(ctx, http.MethodPost, m.standbyURL(name, "/data"), r, http.Header{api.StandbyCopyHeader: {url.QueryEscape(string(raw))}})
	if err != nil {
		return err
	}
	return resp.Body.Close()
}

// AwaitStandby waits for a copy from the active node.
func (m *Master) AwaitStandby(ctx context.Context, name string, have []volume.StandbyCopy) (c volume.StandbyCopy, r io.ReadCloser, err error) {
	if have == nil {
		have = []volume.StandbyCopy{}
	}
	raw, err := json.Marshal(have)
	if err != nil {
		return c, nil, err
	}
	resp, err := m.stream(ctx, http.MethodGet, m.standbyURL(name, "/data?copies="+url.QueryEscape(string(raw))), nil, nil)
	if err != nil {
		return c, nil, err
	}
	if resp.StatusCode == http.StatusNoContent {
		return c, nil, resp.Body.Close()
	}
	head, err := url.QueryUnescape(resp.Header.Get(api.StandbyCopyHeader))
	if err == nil {
		err = json.Unmarshal([]byte(head), &c)
	}
	if err != nil {
		resp.Body.Close()
		return c, nil, fmt.Errorf("the master did not say which copy it sends: %w", err)
	}
	return c, resp.Body, nil
}

// StandbyResult reports how a received copy ended.
func (m *Master) StandbyResult(ctx context.Context, name string, r api.StandbyResult) error {
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	return call(ctx, m.HTTP, http.MethodPost, m.standbyURL(name, "/result"), b, nil)
}

// StandbyLeft asks which copies without a task may be deleted.
func (m *Master) StandbyLeft(ctx context.Context, r api.StandbyLeftRequest) (out api.StandbyLeft, err error) {
	b, err := json.Marshal(r)
	if err != nil {
		return out, err
	}
	err = call(ctx, m.HTTP, http.MethodPost, m.nodeURL("/standby-left"), b, &out)
	return out, err
}
