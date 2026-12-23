package monitor

import (
	"sync"
	"testing"
	"time"
)

func TestCollectSharesSampleButNotPerCoreSlice(t *testing.T) {
	cacheMu.Lock()
	cachedStatus = Status{CPU: -99, CPUPerCore: []float64{1}, Uptime: ^uint64(0)}
	cachedAt = time.Now()
	cacheMu.Unlock()

	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			s := Collect()
			if s.CPU != -99 || s.Goroutines == 0 || s.Uptime == ^uint64(0) || len(s.CPUPerCore) != 1 || s.CPUPerCore[0] != 1 {
				t.Errorf("unexpected cached sample: %+v", s)
				return
			}
			s.CPUPerCore[0]++
		})
	}
	wg.Wait()
	cacheMu.Lock()
	cachedAt = time.Now().Add(-cacheTTL)
	cacheMu.Unlock()
	if Collect().CPU == -99 {
		t.Fatal("expired sample was reused")
	}
}
