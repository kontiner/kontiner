package master

import (
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/savana-id/kontiner/internal/cluster"
	"github.com/savana-id/kontiner/internal/store"
)

// IngressPatience is how long an instance that is to stop goes on running
// while the ingress controller has not confirmed that it no longer sends it
// requests: three times the interval at which Traefik asks for its routes.
var IngressPatience = 15 * time.Second

// Retirement is why an instance still runs that is to stop: the ingress
// controller may send it requests until it has loaded routes without it.
// Like Stop, it is never taken back.
type Retirement struct {
	Since time.Time `json:"since"`
	// Generation is the first ingress configuration without the instance,
	// or 0 while that is not known.
	Generation uint64 `json:"generation,omitempty"`
}

// retiring reports whether a is stopping or about to: it gets no new traffic,
// and does not count as available.
func (a Assignment) retiring() bool { return a.Stop || a.Retire != nil }

// retire stops an instance once no Ingress sends it requests. One that gets
// none from an Ingress stops at once, and so does one with volumes, whose
// replacement waits for it.
func (m *Master) retire(a Assignment, rev int64, nodes map[string]cluster.Node, now time.Time) error {
	if a.retiring() {
		return nil
	}
	if m.simulated || len(a.Volumes) > 0 || !ready(a, nodes) {
		return m.stop(a, rev)
	}
	if routed, err := m.routed(a); err != nil {
		return err
	} else if !routed {
		return m.stop(a, rev)
	}
	a.Retire = &Retirement{Since: now.UTC()}
	if err := m.putAssignment(a, rev); err != nil {
		return err
	}
	m.notify(a.Box) // finishRetiring goes on
	return nil
}

// routed reports whether an Ingress leads to a's workload, in the desired
// revision of its Box or in a's own: the ingress controller may still have
// the routes of that one.
func (m *Master) routed(a Assignment) (bool, error) {
	desired, err := m.GetBox(a.Box)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return false, err
	}
	own, err := m.BoxRevision(a.Box, a.RevisionNum)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return false, err
	}
	for _, rec := range []BoxRecord{desired, own} {
		for _, in := range rec.Bundle.Ingresses {
			for _, s := range rec.Bundle.Services {
				if s.Name == in.Spec.Service && s.Spec.Workload == a.Workload {
					return true, nil
				}
			}
		}
	}
	return false, nil
}

// finishRetiring stops the retiring instances that the ingress controller has
// let go of, or did not within IngressPatience. It looks at every Box, so
// none is left behind when the operation that retired it ends early.
func (m *Master) finishRetiring(now time.Time) error {
	all, revs, err := m.assignments()
	if err != nil {
		return err
	}
	var left []Assignment
	for _, a := range all {
		if a.Retire != nil && !a.Stop {
			left = append(left, a)
		}
	}
	if len(left) == 0 {
		return nil
	}
	nodes, _, err := m.nodeMap()
	if err != nil {
		return err
	}
	if err := m.refreshIngress(); err != nil {
		return err
	}
	c, _, err := m.ingressConfig()
	if err != nil {
		return err
	}
	acked, _, err := m.ingressAck()
	if err != nil {
		return err
	}
	// Another refresh, which began before the instance retired, can have won.
	routed := map[string]bool{}
	for _, r := range c.Routes {
		for _, b := range r.Backends {
			routed[b.Instance] = true
		}
	}
	var errs []error
	for _, a := range left {
		rev, gen := revs[a.InstanceID], a.Retire.Generation
		if gen == 0 && !routed[a.InstanceID] {
			gen = c.Generation
		}
		switch {
		case !ready(a, nodes), gen > 0 && acked >= gen:
			err = m.stop(a, rev)
		case now.Sub(a.Retire.Since) >= IngressPatience:
			if err = m.warnUnconfirmed(a); err == nil {
				err = m.stop(a, rev)
			}
		case gen != a.Retire.Generation:
			a.Retire = &Retirement{Since: a.Retire.Since, Generation: gen}
			err = m.writeAssignment(a, rev)
		default:
			err = nil
		}
		if errors.Is(err, store.ErrConflict) {
			m.notify(a.Box) // a status report moved first
		} else if err != nil {
			errs = append(errs, fmt.Errorf("retire %s: %w", a.InstanceID, err))
		}
	}
	return errors.Join(errs...)
}

// warnUnconfirmed records, with the operation of the Box, that a stops though
// the ingress controller may still send it requests.
func (m *Master) warnUnconfirmed(a Assignment) error {
	msg := fmt.Sprintf("the ingress controller did not confirm within %s that it no longer uses %s; stopping it anyway, so requests may fail with 502", IngressPatience, a.InstanceID)
	op, ok, err := m.Operations.Active(boxTarget(a.Box))
	if err != nil {
		return err
	}
	if !ok {
		log.Printf("box %s: %s", a.Box, msg)
		return nil
	}
	return m.progressOnce(op, msg)
}
