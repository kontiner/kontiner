package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
)

// Several masters can share one etcd, and one of them leads. It holds a key
// with a lease, which etcd deletes when the leader has not renewed it for
// LeaderTTL. The next one in the queue leads then.
//
// A leader that was only slow, or cut off, does not know at once that it is
// one no more. So each of its writes is a transaction that also requires its
// key (see commit): etcd refuses the write once the key is gone.

// LeaderTTL is how long after its last renewal a leader stops being one.
const LeaderTTL = 10 * time.Second

// ErrNotLeader means that this process led and does no more: another one may
// have changed the state since. It has to start anew.
var ErrNotLeader = errors.New("store: this master is not the leader any more")

// leadership is held while its key exists with this create revision.
type leadership struct {
	session *concurrency.Session
	key     string
	rev     int64
}

func leaderPrefix(prefix string) string { return strings.TrimSuffix(prefix, "/") + ".meta/leader" }

// Lead waits until this process leads, or ctx ends. Others see it as name.
// When another one leads, waiting is called once with its name. An embedded
// etcd without peers is locked by its only process, which leads at once.
//
// What was read before may be out of date when it returns; the epoch is read
// anew.
func (e *EtcdKV) Lead(ctx context.Context, name string, waiting func(leader string)) error {
	if !e.shared {
		return nil
	}
	outer := ctx
	if e.embedded != nil { // it stops when this member is removed
		var cancel context.CancelFunc
		ctx, cancel = context.WithCancel(ctx)
		defer cancel()
		go func() {
			select {
			case <-e.embedded.Server.StopNotify():
				cancel()
			case <-ctx.Done():
			}
		}()
	}
	// etcd refuses calls for a moment, such as while its members choose a leader
	// among themselves. That is no reason to stop waiting.
	var failing time.Time
	for {
		began := time.Now()
		l, err := e.campaign(ctx, name, waiting)
		if err == nil {
			e.lead.Store(l)
			if err = e.loadEpoch(); err == nil {
				return nil
			}
			e.lead.Store(nil)
			_ = l.session.Close()
		}
		if outer.Err() != nil {
			return outer.Err()
		}
		if ctx.Err() != nil {
			return fmt.Errorf("%w: the embedded etcd stopped: this master is no member any more (kt master member list on another one), or see its log", ErrEtcdUnavailable)
		}
		if failing.IsZero() || time.Since(began) > leadRetry {
			failing = time.Now()
		}
		if time.Since(failing) > leadGiveUp {
			return fmt.Errorf("%w: wait to lead: %v", ErrEtcdUnavailable, err)
		}
		waiting = nil // said already
		select {
		case <-ctx.Done():
		case <-time.After(leadRetry):
		}
	}
}

const (
	leadRetry  = time.Second
	leadGiveUp = time.Minute
)

// campaign waits once until this process leads.
func (e *EtcdKV) campaign(ctx context.Context, name string, waiting func(leader string)) (*leadership, error) {
	s, err := concurrency.NewSession(e.client, concurrency.WithTTL(int(LeaderTTL/time.Second)))
	if err != nil {
		return nil, err
	}
	el := concurrency.NewElection(s, leaderPrefix(e.prefix))
	if waiting != nil {
		if r, err := el.Leader(ctx); err == nil && len(r.Kvs) > 0 {
			waiting(string(r.Kvs[0].Value))
		}
	}
	// The lease of one that waits can end too, such as while etcd itself
	// chooses a leader. To win with it would be to lose at once, and a master
	// that ends for that takes its member of etcd along.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-s.Done():
			cancel()
		case <-ctx.Done():
		}
	}()
	err = el.Campaign(ctx, name)
	if err == nil {
		select {
		case <-s.Done():
			err = errors.New("its lease has ended")
		default:
		}
	}
	if err != nil {
		_ = s.Close() // its place in the queue goes with it
		return nil, err
	}
	return &leadership{session: s, key: el.Key(), rev: el.Rev()}, nil
}

// Lost is closed when this process leads no more because it could not renew
// its lease. It is nil, and never closes, where Lead had nothing to win.
func (e *EtcdKV) Lost() <-chan struct{} {
	if l := e.lead.Load(); l != nil {
		return l.session.Done()
	}
	return nil
}

// resign lets the next one lead at once.
func (e *EtcdKV) resign() {
	if l := e.lead.Load(); l != nil {
		_ = l.session.Close()
	}
}

// commit does op if cmps hold, and if this process still leads in case it did:
// false when a cmp does not hold, ErrNotLeader when it does not lead.
func (e *EtcdKV) commit(ctx context.Context, op clientv3.Op, cmps ...clientv3.Cmp) (*clientv3.TxnResponse, bool, error) {
	l := e.lead.Load()
	if l == nil {
		r, err := e.client.Txn(ctx).If(cmps...).Then(op).Commit()
		if err != nil {
			return nil, false, wrap(err)
		}
		return r, r.Succeeded, nil
	}
	cmps = append(cmps, clientv3.Compare(clientv3.CreateRevision(l.key), "=", l.rev))
	r, err := e.client.Txn(ctx).If(cmps...).Then(op).Else(clientv3.OpGet(l.key)).Commit()
	if err != nil {
		return nil, false, wrap(err)
	}
	if !r.Succeeded {
		if kvs := r.Responses[0].GetResponseRange().Kvs; len(kvs) == 0 || kvs[0].CreateRevision != l.rev {
			return nil, false, ErrNotLeader
		}
	}
	return r, r.Succeeded, nil
}
