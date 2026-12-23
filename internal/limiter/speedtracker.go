package limiter

import (
	"sync"
	"sync/atomic"

	"golang.org/x/time/rate"
)

// SpeedTrackerLogCallback is called when bucket updates occur.
type SpeedTrackerLogCallback func(msg string)

type userPair struct {
	up, down *rate.Limiter
}

type speedSpec struct {
	id, mbps int
}

// SpeedTracker shares two independent token buckets across a user's connections.
type SpeedTracker struct {
	limiter *Limiter
	mu      sync.RWMutex
	buckets map[int]*userPair
	uuidMap map[string]speedSpec // only users with a configured speed limit

	// A user can have a limit before their first connection creates buckets.
	hasConfiguredLimits atomic.Bool
	hasLimits           atomic.Bool
	logFunc             SpeedTrackerLogCallback
}

func NewSpeedTracker(l *Limiter) *SpeedTracker {
	return &SpeedTracker{limiter: l, buckets: make(map[int]*userPair)}
}

func (t *SpeedTracker) SetLogCallback(f SpeedTrackerLogCallback) {
	t.mu.Lock()
	t.logFunc = f
	t.mu.Unlock()
}

func bucketParams(mbps int) (rate.Limit, int) {
	bytesPerSec := mbps * 125_000
	return rate.Limit(bytesPerSec), max(bytesPerSec, 64*1024)
}

// UpdateBuckets publishes the lookup and rate together so a concurrent first
// connection cannot recreate a removed bucket or install a stale speed.
func (t *SpeedTracker) UpdateBuckets() {
	t.mu.Lock()
	// UpdateUsers replaces the entire map and never mutates published entries.
	t.limiter.mu.RLock()
	currentUsers := t.limiter.users
	t.limiter.mu.RUnlock()

	index := make(map[string]speedSpec)
	configured := false
	for _, user := range currentUsers {
		if user.SpeedLimit > 0 {
			configured = true
			if user.UUID != "" {
				index[user.UUID] = speedSpec{id: user.ID, mbps: user.SpeedLimit}
			}
		}
	}
	for id, pair := range t.buckets {
		speed := currentUsers[id].SpeedLimit
		if speed <= 0 {
			delete(t.buckets, id)
			continue
		}
		limit, burst := bucketParams(speed)
		for _, lim := range []*rate.Limiter{pair.up, pair.down} {
			lim.SetLimit(limit)
			lim.SetBurst(burst)
		}
	}
	t.uuidMap = index
	t.hasConfiguredLimits.Store(configured)
	t.hasLimits.Store(len(t.buckets) > 0)
	logFunc := t.logFunc
	t.mu.Unlock()

	if logFunc != nil {
		logFunc("buckets updated")
	}
}

// GetLimiter keeps the single-bucket lookup for kernels such as Xray.
func (t *SpeedTracker) GetLimiter(user string) *rate.Limiter {
	_, down := t.GetLimiters(user)
	return down
}

// GetLimiters lazily creates both directions on the first limited connection.
func (t *SpeedTracker) GetLimiters(user string) (up, down *rate.Limiter) {
	if !t.hasConfiguredLimits.Load() && !t.hasLimits.Load() {
		return nil, nil
	}
	t.mu.RLock()
	spec, ok := t.uuidMap[user]
	if !ok {
		t.mu.RUnlock()
		return nil, nil
	}
	pair := t.buckets[spec.id]
	t.mu.RUnlock()
	if pair != nil {
		return pair.up, pair.down
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	spec, ok = t.uuidMap[user]
	if !ok {
		return nil, nil
	}
	pair = t.buckets[spec.id]
	if pair == nil {
		limit, burst := bucketParams(spec.mbps)
		pair = &userPair{up: rate.NewLimiter(limit, burst), down: rate.NewLimiter(limit, burst)}
		t.buckets[spec.id] = pair
		t.hasLimits.Store(true)
	}
	return pair.up, pair.down
}

// HasLimits reports whether any speed buckets are active.
func (t *SpeedTracker) HasLimits() bool {
	return t.hasLimits.Load()
}

func (t *SpeedTracker) LimitedUserCount() int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return len(t.buckets)
}
