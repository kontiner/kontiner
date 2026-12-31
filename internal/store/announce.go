package store

import (
	"context"
	"strings"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
)

// Masters that share an etcd leave a line about themselves there, which the
// one that leads and its clients use to find the others. It lies outside the
// state, so that no backup holds it and a master that does not lead can write
// it.

// announceTTL is how long a line outlives its master. It is long, because
// clients should know a master that is only off for a while.
const announceTTL = 24 * time.Hour

func announcePrefix(prefix string) string {
	return strings.TrimSuffix(prefix, "/") + ".meta/masters/"
}

// Shared reports whether other masters can use this etcd too.
func (e *EtcdKV) Shared() bool { return e.shared }

// Announce leaves value under name, and keeps it as long as this process runs.
func (e *EtcdKV) Announce(name string, value []byte) error {
	s, err := concurrency.NewSession(e.client, concurrency.WithTTL(int(announceTTL/time.Second)))
	if err != nil {
		return wrap(err)
	}
	ctx, cancel := e.ctx()
	defer cancel()
	_, err = e.client.Put(ctx, announcePrefix(e.prefix)+name, string(value), clientv3.WithLease(s.Lease()))
	return wrap(err)
}

// Announced returns what the masters left, by name.
func (e *EtcdKV) Announced(ctx context.Context) (map[string][]byte, error) {
	p := announcePrefix(e.prefix)
	r, err := e.client.Get(ctx, p, clientv3.WithPrefix())
	if err != nil {
		return nil, wrap(err)
	}
	out := map[string][]byte{}
	for _, kv := range r.Kvs {
		out[strings.TrimPrefix(string(kv.Key), p)] = kv.Value
	}
	return out, nil
}

func (e *EtcdKV) forget(name string) error {
	ctx, cancel := e.ctx()
	defer cancel()
	_, err := e.client.Delete(ctx, announcePrefix(e.prefix)+name)
	return wrap(err)
}
