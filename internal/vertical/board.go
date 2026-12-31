package vertical

import (
	"sort"
	"sync"
	"time"
)

// Status is the latest recommendation for one workload.
type Status struct {
	Workload string
	At       time.Time
	Current  Resources
	Recommendation
}

// Board keeps the latest recommendation per workload for display (metrics, CLI). Safe for concurrent use.
type Board struct {
	mu sync.Mutex
	m  map[string]Status
}

// NewBoard returns an empty Board.
func NewBoard() *Board { return &Board{m: map[string]Status{}} }

// Set records a workload's latest recommendation.
func (b *Board) Set(s Status) {
	b.mu.Lock()
	b.m[s.Workload] = s
	b.mu.Unlock()
}

// Forget drops a workload (deleted).
func (b *Board) Forget(workload string) {
	b.mu.Lock()
	delete(b.m, workload)
	b.mu.Unlock()
}

// Statuses returns all recommendations sorted by workload.
func (b *Board) Statuses() []Status {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]Status, 0, len(b.m))
	for _, s := range b.m {
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Workload < out[j].Workload })
	return out
}
