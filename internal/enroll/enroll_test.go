package enroll

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/savana-id/kontiner/internal/store"
)

func newStore(t *testing.T) *Store {
	t.Helper()
	return NewStore(store.NewMemKV())
}

func TestIssueAndRedeem(t *testing.T) {
	s := newStore(t)
	tokenString, rec, err := s.Issue(time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if rec.Redeemed {
		t.Error("new token should not be redeemed")
	}

	redeemed, err := s.Redeem(tokenString, "worker-a")
	if err != nil {
		t.Fatalf("Redeem: %v", err)
	}
	if !redeemed.Redeemed || redeemed.RedeemedBy != "worker-a" {
		t.Errorf("unexpected redeemed token: %+v", redeemed)
	}

	// Second redeem of the same token fails.
	if _, err := s.Redeem(tokenString, "worker-b"); !errors.Is(err, ErrRedeemed) {
		t.Errorf("second redeem err = %v, want ErrRedeemed", err)
	}
}

func TestRedeemWrongSecret(t *testing.T) {
	s := newStore(t)
	tokenString, _, err := s.Issue(time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	id, _, _ := cut(tokenString)
	if _, err := s.Redeem(id+".deadbeef", "worker-a"); !errors.Is(err, ErrBadSecret) {
		t.Errorf("err = %v, want ErrBadSecret", err)
	}
}

func TestRedeemUnknown(t *testing.T) {
	s := newStore(t)
	if _, err := s.Redeem("nope.secret", "worker-a"); !errors.Is(err, ErrNotFound) {
		t.Errorf("err = %v, want ErrNotFound", err)
	}
}

func TestRedeemExpired(t *testing.T) {
	s := newStore(t)
	// Fix time so the token is already expired when redeemed.
	base := time.Now()
	s.now = func() time.Time { return base }
	tokenString, _, err := s.Issue(time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	s.now = func() time.Time { return base.Add(2 * time.Minute) }
	if _, err := s.Redeem(tokenString, "worker-a"); !errors.Is(err, ErrExpired) {
		t.Errorf("err = %v, want ErrExpired", err)
	}
}

func TestRedeemMalformed(t *testing.T) {
	s := newStore(t)
	if _, err := s.Redeem("no-dot-here", "worker-a"); err == nil {
		t.Error("malformed token should error")
	}
}

func TestPersistAcrossStores(t *testing.T) {
	kv := store.NewMemKV()
	s1 := NewStore(kv)
	tokenString, _, err := s1.Issue(time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	// Another master over the same state sees and can redeem the token.
	s2 := NewStore(kv)
	if _, err := s2.Redeem(tokenString, "worker-a"); err != nil {
		t.Errorf("redeem via reopened store: %v", err)
	}
}

// TestConcurrentRedeemExactlyOnce ensures that the compare-and-swap keeps a token
// one-time even when many goroutines redeem it at once.
func TestConcurrentRedeemExactlyOnce(t *testing.T) {
	s := newStore(t)
	tokenString, _, err := s.Issue(time.Hour)
	if err != nil {
		t.Fatal(err)
	}

	const n = 24
	var wins int64
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			if _, err := s.Redeem(tokenString, "worker"); err == nil {
				atomic.AddInt64(&wins, 1)
			}
		}()
	}
	wg.Wait()
	if wins != 1 {
		t.Errorf("concurrent redeem winners = %d, want 1", wins)
	}
}

func cut(s string) (string, string, bool) {
	for i := 0; i < len(s); i++ {
		if s[i] == '.' {
			return s[:i], s[i+1:], true
		}
	}
	return s, "", false
}

func TestPruneAddClear(t *testing.T) {
	s := newStore(t)
	base := time.Now()
	s.now = func() time.Time { return base }
	old, _, _ := s.Issue(time.Hour)
	redeemed, rec, _ := s.Issue(time.Hour)
	if _, err := s.Redeem(redeemed, "a"); err != nil {
		t.Fatal(err)
	}
	if err := s.Add([]Token{rec}); err != nil { // as it was before
		t.Fatal(err)
	}
	if _, err := s.Redeem(redeemed, "b"); !errors.Is(err, ErrRedeemed) {
		t.Errorf("adding a token made it valid again: %v", err)
	}
	base = base.Add(2 * time.Hour)
	if _, _, err := s.Issue(time.Hour); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Redeem(old, "a"); !errors.Is(err, ErrExpired) {
		t.Errorf("%v, want ErrExpired", err)
	}
	base = base.Add(keepExpired + 2*time.Hour)
	if _, _, err := s.Issue(time.Hour); err != nil {
		t.Fatal(err)
	}
	if all, err := s.List(); err != nil || len(all) != 1 {
		t.Errorf("%d tokens left, want the last one: %v", len(all), err)
	}
	if err := s.Clear(); err != nil {
		t.Fatal(err)
	}
	if all, _ := s.List(); len(all) != 0 {
		t.Errorf("not cleared: %v", all)
	}
}
