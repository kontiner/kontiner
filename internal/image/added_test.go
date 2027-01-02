package image

import (
	"context"
	"errors"
	"testing"
)

type fakeLimiter struct {
	used, limit uint64
	err         error
}

func (fakeLimiter) Create(context.Context, string) error          { return nil }
func (fakeLimiter) Limit(context.Context, string, int64) error    { return nil }
func (fakeLimiter) Destroy(context.Context, string) (bool, error) { return true, nil }
func (f fakeLimiter) Measure(string) (uint64, uint64, error)      { return f.used, f.limit, f.err }

func TestAdded(t *testing.T) {
	// The image was measured as 300, and the instance may add 100.
	for used, want := range map[uint64]uint64{250: 0, 300: 0, 340: 40, 400: 100, 410: 100} {
		if got, err := (RootFS{Limiter: fakeLimiter{used: used, limit: 400}}).Added("/x", 100); got != want || err != nil {
			t.Errorf("%d: got %d, want %d, %v", used, got, want, err)
		}
	}
	if _, err := (RootFS{}).Added("/x", 100); !errors.Is(err, ErrNoLimiter) {
		t.Errorf("no limiter: %v", err)
	}
	if _, err := (RootFS{Limiter: fakeLimiter{err: errors.New("off")}}).Added("/x", 100); err == nil {
		t.Error("an error is lost")
	}
}
