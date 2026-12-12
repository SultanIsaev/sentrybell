package latency

import (
	"sync/atomic"
	"time"
)

var bounds = [...]time.Duration{
	time.Microsecond, 10 * time.Microsecond, 50 * time.Microsecond, 100 * time.Microsecond,
	500 * time.Microsecond, time.Millisecond, 5 * time.Millisecond, 10 * time.Millisecond,
	50 * time.Millisecond, 100 * time.Millisecond, 500 * time.Millisecond, time.Second,
	5 * time.Second, 15 * time.Second, time.Minute,
}

// Histogram uses exclusive buckets. Its size does not depend on the stream,
// symbol count, or number of active users.
type Histogram struct {
	buckets [len(bounds) + 1]atomic.Uint64
	total   atomic.Uint64
	ahead   atomic.Uint64
}

type Snapshot struct {
	UpperBoundNS [len(bounds)]int64      `json:"upper_bound_ns"`
	Buckets      [len(bounds) + 1]uint64 `json:"buckets"`
	Count        uint64                  `json:"count"`
	TotalNS      uint64                  `json:"total_ns"`
	ClockAhead   uint64                  `json:"clock_ahead_count,omitempty"`
}

func (h *Histogram) Observe(elapsed time.Duration) {
	if elapsed < 0 {
		h.ahead.Add(1)
		return
	}
	h.total.Add(uint64(elapsed))
	for i, upper := range bounds {
		if elapsed <= upper {
			h.buckets[i].Add(1)
			return
		}
	}
	h.buckets[len(bounds)].Add(1)
}

func (h *Histogram) Snapshot() Snapshot {
	result := Snapshot{TotalNS: h.total.Load(), ClockAhead: h.ahead.Load()}
	for i, bucket := range bounds {
		result.UpperBoundNS[i] = int64(bucket)
	}
	for i := range h.buckets {
		result.Buckets[i] = h.buckets[i].Load()
		result.Count += result.Buckets[i]
	}
	return result
}
