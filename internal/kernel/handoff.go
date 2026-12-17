package kernel

import "sync"

// TrafficHandoff separates cumulative counters of successive instances.
// Observe, Retire and Finish are serialized by each kernel's lifecycle lock.
// Draining workers only publish unreported deltas, never old device state.
type TrafficHandoff struct {
	last    map[int][2]int64
	restore func(map[int][2]int64)
	reset   func()
	workers sync.WaitGroup
	stop    chan struct{}
}

func (h *TrafficHandoff) SetTrafficHandoff(restore func(map[int][2]int64), reset func()) {
	h.restore, h.reset = restore, reset
}

// Observe takes ownership of a read-only counter snapshot.
func (h *TrafficHandoff) Observe(traffic map[int][2]int64) { h.last = traffic }

func (h *TrafficHandoff) Retire(collect func(<-chan struct{}) map[int][2]int64) {
	previous := h.last
	h.last = nil
	if h.reset != nil {
		h.reset()
	}
	if h.stop == nil {
		h.stop = make(chan struct{})
	}
	stop := h.stop
	restore := h.restore
	h.workers.Add(1)
	go func() {
		defer h.workers.Done()
		final := collect(stop)
		if restore == nil {
			return
		}
		for id, total := range final {
			base := previous[id]
			delta := [2]int64{max(total[0]-base[0], 0), max(total[1]-base[1], 0)}
			if delta == [2]int64{} {
				delete(final, id)
			} else {
				final[id] = delta
			}
		}
		if len(final) > 0 {
			restore(final)
		}
	}()
}

// Finish shortens a background hot-reload drain when the process stops.
func (h *TrafficHandoff) Finish() {
	if h.stop != nil {
		close(h.stop)
		h.stop = nil
	}
	h.workers.Wait()
	h.last = nil
}
