package store

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// sharedEtcd runs an etcd and returns a way to open it as a master would open
// an external one.
func sharedEtcd(t *testing.T) (*EtcdKV, func() *EtcdKV) {
	t.Helper()
	dir := t.TempDir()
	srv := openTestEtcd(t, dir)
	ep, err := os.ReadFile(filepath.Join(dir, "etcd.endpoint"))
	if err != nil {
		t.Fatal(err)
	}
	return srv, func() *EtcdKV {
		kv, err := OpenEtcd(EtcdOptions{Endpoints: []string{string(ep)}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { kv.Close() })
		return kv
	}
}

func lead(t *testing.T, kv *EtcdKV, name string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := kv.Lead(ctx, name, nil); err != nil {
		t.Fatalf("%s: %v", name, err)
	}
}

func TestLeader(t *testing.T) {
	srv, open := sharedEtcd(t)
	a, b := open(), open()
	lead(t, a, "a")
	rev, err := a.Put("node/x", []byte("1"), 0)
	if err != nil {
		t.Fatal(err)
	}
	// While it leads, a write that does not fit is a conflict as always.
	if _, err := a.Put("node/x", []byte("2"), 0); !errors.Is(err, ErrConflict) {
		t.Errorf("create twice: %v", err)
	}
	if _, err := a.Put("node/x", []byte("2"), rev+5); !errors.Is(err, ErrConflict) {
		t.Errorf("stale: %v", err)
	}
	if err := a.Delete("node/x", rev+5); !errors.Is(err, ErrConflict) {
		t.Errorf("stale delete: %v", err)
	}
	if err := a.Delete("node/none", -1); !errors.Is(err, ErrNotFound) {
		t.Errorf("delete of nothing: %v", err)
	}
	if all, _ := a.List(""); len(all) != 1 {
		t.Errorf("the leader's key is listed: %v", all)
	}

	// Another one waits, and gives up when it is told to.
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	seen := ""
	err = b.Lead(ctx, "b", func(l string) { seen = l })
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) || seen != "a" {
		t.Fatalf("%v, saw %q", err, seen)
	}
	if b.Lost() != nil {
		t.Error("it never led")
	}

	// A restore in between raises the epoch, which the next leader has to see.
	if _, err := srv.client.Put(context.Background(), srv.metaKey, "7"); err != nil {
		t.Fatal(err)
	}
	got := make(chan error, 1)
	go func() { got <- b.Lead(context.Background(), "b", nil) }()
	select {
	case err := <-got:
		t.Fatalf("two leaders: %v", err)
	case <-time.After(300 * time.Millisecond):
	}
	// The lease of a ends without a knowing, as after a long pause.
	if _, err := srv.client.Revoke(context.Background(), a.lead.Load().session.Lease()); err != nil {
		t.Fatal(err)
	}
	if err := <-got; err != nil {
		t.Fatal(err)
	}
	if b.Epoch() != 7 {
		t.Errorf("epoch %d, want 7", b.Epoch())
	}
	for what, err := range map[string]error{
		"put":           func() error { _, err := a.Put("node/x", []byte("old"), -1); return err }(),
		"put at a rev":  func() error { _, err := a.Put("node/x", []byte("old"), rev); return err }(),
		"create":        func() error { _, err := a.Put("node/y", []byte("old"), 0); return err }(),
		"delete":        a.Delete("node/x", -1),
		"delete at rev": a.Delete("node/x", rev),
	} {
		if !errors.Is(err, ErrNotLeader) {
			t.Errorf("%s of an old leader: %v", what, err)
		}
	}
	if it, err := b.Get("node/x"); err != nil || string(it.Value) != "1" {
		t.Errorf("%+v %v", it, err)
	}
	select {
	case <-a.Lost():
	case <-time.After(15 * time.Second):
		t.Error("the old leader was not told")
	}
	// One that ends lets the next lead at once, not after the lease.
	c := open()
	go func() { got <- c.Lead(context.Background(), "c", nil) }()
	time.Sleep(200 * time.Millisecond)
	start := time.Now()
	b.Close()
	if err := <-got; err != nil || time.Since(start) > LeaderTTL/2 {
		t.Errorf("%v after %s", err, time.Since(start))
	}
}

// A leader that is gone without a word is replaced once its lease has ended.
func TestLeaderCrash(t *testing.T) {
	t.Parallel()
	_, open := sharedEtcd(t)
	a, b := open(), open()
	lead(t, a, "a")
	a.lead.Load().session.Orphan() // renews it no more
	start := time.Now()
	lead(t, b, "b")
	if d := time.Since(start); d < LeaderTTL/2 || d > LeaderTTL+4*time.Second {
		t.Errorf("replaced after %s", d)
	}
	if _, err := a.Put("node/x", []byte("1"), -1); !errors.Is(err, ErrNotLeader) {
		t.Errorf("the old one writes: %v", err)
	}
}

// Its only process leads an embedded etcd, without a lease.
func TestLeaderEmbedded(t *testing.T) {
	kv := openTestEtcd(t, t.TempDir())
	lead(t, kv, "a")
	if kv.Lost() != nil {
		t.Error("can be lost")
	}
	r, err := kv.client.Get(context.Background(), leaderPrefix(kv.prefix), clientv3.WithPrefix())
	if err != nil || len(r.Kvs) != 0 {
		t.Errorf("%v %v", r, err)
	}
}

// One that waits stays in the queue when its lease ends.
func TestLeaseOfWaitingEnds(t *testing.T) {
	srv, open := sharedEtcd(t)
	a, b := open(), open()
	lead(t, a, "a")
	done := make(chan error, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	go func() { done <- b.Lead(ctx, "b", nil) }()
	queue := func() []int64 { // the leases, first the leader's
		r, err := srv.client.Get(ctx, leaderPrefix(a.prefix)+"/", append(clientv3.WithLastCreate(), clientv3.WithLimit(0), clientv3.WithSort(clientv3.SortByCreateRevision, clientv3.SortAscend))...)
		if err != nil {
			t.Fatal(err)
		}
		var out []int64
		for _, kv := range r.Kvs {
			out = append(out, kv.Lease)
		}
		return out
	}
	wait := func(what string, ok func([]int64) bool) []int64 {
		t.Helper()
		for ctx.Err() == nil {
			if q := queue(); ok(q) {
				return q
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatal(what)
		return nil
	}
	old := wait("b does not wait", func(q []int64) bool { return len(q) == 2 })[1]
	if _, err := srv.client.Revoke(ctx, clientv3.LeaseID(old)); err != nil {
		t.Fatal(err)
	}
	wait("b does not wait again", func(q []int64) bool { return len(q) == 2 && q[1] != old })
	select {
	case err := <-done:
		t.Fatalf("it stopped waiting: %v", err)
	default:
	}
	a.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if _, err := b.Put("node/x", []byte("1"), 0); err != nil {
		t.Errorf("it leads and cannot write: %v", err)
	}
}
