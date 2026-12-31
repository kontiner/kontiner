package worker

import "testing"

func TestDiskPressureHysteresis(t *testing.T) {
	const gib = 1 << 30
	p := &DiskPressure{MinFreeBytes: 5 * gib, MinFreeRatio: 0.05}
	total := int64(200 * gib) // ratio threshold 10 GiB > 5 GiB
	steps := []struct {
		free int64
		want bool
	}{
		{50 * gib, false},
		{10*gib + 1, false},
		{9 * gib, true},        // below 10 GiB
		{10*gib + gib/2, true}, // above threshold but inside 10% release margin
		{11 * gib, false},      // ≥ 11 GiB clears
		{10 * gib, false},      // exactly at threshold is not pressure
	}
	for i, s := range steps {
		if got := p.Observe(s.free, total); got != s.want {
			t.Errorf("step %d free=%d: pressure=%v, want %v", i, s.free/gib, got, s.want)
		}
	}
}

// 5 GiB is more than some disks have: at most a tenth must stay free.
func TestDiskPressureOnSmallDisk(t *testing.T) {
	const gib = 1 << 30
	p := &DiskPressure{MinFreeBytes: 5 * gib, MinFreeRatio: 0.05, MaxFreeRatio: 0.10}
	for _, c := range []struct {
		free, total int64
		want        bool
	}{{2 * gib, 10 * gib, false}, {gib - 1, 10 * gib, true}, {2 * gib, 10 * gib, false},
		{6 * gib, 80 * gib, false}, {4 * gib, 80 * gib, true}, {0, 0, false}, {60 * gib, 1000 * gib, false}} {
		if got := p.Observe(c.free, c.total); got != c.want {
			t.Errorf("%d of %d GiB: %v, want %v", c.free/gib, c.total/gib, got, c.want)
		}
	}
}
