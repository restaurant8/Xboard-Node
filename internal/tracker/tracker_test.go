package tracker

import (
	"math"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestProcess_InitialTraffic(t *testing.T) {
	tr := New()
	cumTraffic := map[int][2]int64{
		1: {100, 200},
		2: {50, 80},
	}
	aliveIPs := map[int]map[string]bool{
		1: {"1.1.1.1": true},
		2: {"2.2.2.2": true},
	}
	tr.Process(cumTraffic, aliveIPs, 2)

	flushed := tr.FlushTraffic()
	if flushed[1] != [2]int64{100, 200} {
		t.Errorf("user 1 traffic: got %v", flushed[1])
	}
	if flushed[2] != [2]int64{50, 80} {
		t.Errorf("user 2 traffic: got %v", flushed[2])
	}
}

func TestProcess_DeltaCalculation(t *testing.T) {
	tr := New()

	// First tick
	tr.Process(map[int][2]int64{1: {100, 200}}, nil, 1)

	// Second tick — counters advanced
	tr.Process(map[int][2]int64{1: {300, 500}}, nil, 1)

	flushed := tr.FlushTraffic()
	// Total: first tick 100/200 + delta 200/300 = 300/500
	if flushed[1] != [2]int64{300, 500} {
		t.Errorf("accumulated: got %v, want [300,500]", flushed[1])
	}
}

func TestProcess_CounterReset(t *testing.T) {
	tr := New()

	// First tick with high counters
	tr.Process(map[int][2]int64{1: {1000, 2000}}, nil, 1)
	tr.FlushTraffic() // clear accumulator

	// Counter reset (new value < old value) — treat as fresh
	tr.Process(map[int][2]int64{1: {50, 80}}, nil, 1)

	flushed := tr.FlushTraffic()
	if flushed[1] != [2]int64{50, 80} {
		t.Errorf("counter reset: got %v, want [50,80]", flushed[1])
	}
}

func TestProcess_UserDisappears(t *testing.T) {
	tr := New()

	// Tick 1: user present
	tr.Process(map[int][2]int64{1: {100, 200}}, nil, 1)

	// Tick 2: user gone
	tr.Process(map[int][2]int64{}, nil, 0)

	// Tick 3: user reappears — should count full bytes (treated as new)
	tr.Process(map[int][2]int64{1: {50, 30}}, nil, 1)

	flushed := tr.FlushTraffic()
	// First tick: 100/200, tick 2: 0, tick 3: 50/30 = total 150/230
	if flushed[1] != [2]int64{150, 230} {
		t.Errorf("after disappear: got %v, want [150,230]", flushed[1])
	}
}

func TestProcess_ZeroTraffic(t *testing.T) {
	tr := New()
	tr.Process(map[int][2]int64{}, nil, 0)

	if tr.HasTraffic() {
		t.Error("expected no traffic for empty input")
	}
}

func TestFlushTraffic(t *testing.T) {
	tr := New()
	tr.Process(map[int][2]int64{
		1: {100, 200},
		2: {50, 80},
	}, nil, 2)

	flushed := tr.FlushTraffic()
	if flushed[1] != [2]int64{100, 200} {
		t.Errorf("flushed user 1: got %v", flushed[1])
	}
	if flushed[2] != [2]int64{50, 80} {
		t.Errorf("flushed user 2: got %v", flushed[2])
	}

	// After flush, should be empty
	if tr.HasTraffic() {
		t.Error("expected no traffic after flush")
	}
	flushed2 := tr.FlushTraffic()
	if len(flushed2) != 0 {
		t.Errorf("expected empty after second flush, got %v", flushed2)
	}
}

func TestRestoreTraffic(t *testing.T) {
	tr := New()
	tr.Process(map[int][2]int64{1: {100, 200}}, nil, 1)

	flushed := tr.FlushTraffic()
	tr.RestoreTraffic(flushed)

	if !tr.HasTraffic() {
		t.Error("expected traffic after restore")
	}

	restored := tr.FlushTraffic()
	if restored[1] != [2]int64{100, 200} {
		t.Errorf("restored: got %v", restored[1])
	}
}

func TestRestoreTraffic_Additive(t *testing.T) {
	tr := New()

	// Two ticks accumulate
	tr.Process(map[int][2]int64{1: {100, 200}}, nil, 1)
	tr.Process(map[int][2]int64{1: {200, 400}}, nil, 1)

	// Flush and restore
	first := tr.FlushTraffic()
	tr.RestoreTraffic(first)

	// Generate additional traffic
	tr.Process(map[int][2]int64{1: {250, 500}}, nil, 1)

	final := tr.FlushTraffic()
	// Restored: 200/400 (initial 100/200 + delta 100/200) + new delta 50/100 = 250/500
	if final[1][0] != 250 || final[1][1] != 500 {
		t.Errorf("additive restore: got %v", final[1])
	}
}

func TestFlushAliveIPs(t *testing.T) {
	tr := New()
	aliveIPs := map[int]map[string]bool{
		1: {"1.1.1.1": true, "2.2.2.2": true},
		2: {"3.3.3.3": true},
	}
	tr.Process(map[int][2]int64{1: {100, 200}, 2: {30, 40}}, aliveIPs, 3)

	flushed := tr.FlushAliveIPs()
	if len(flushed[1]) != 2 {
		t.Errorf("user 1 IPs: got %d, want 2", len(flushed[1]))
	}
	if len(flushed[2]) != 1 {
		t.Errorf("user 2 IPs: got %d, want 1", len(flushed[2]))
	}

	// Without another Process call, hash is same → returns nil (skip duplicate)
	flushed2 := tr.FlushAliveIPs()
	if flushed2 != nil {
		t.Errorf("expected nil on duplicate flush, got %v", flushed2)
	}
}

func TestFlushAliveIPs_PeriodicRefreshBeforePanelTTL(t *testing.T) {
	tr := New()
	now := time.Unix(1700000000, 0)
	tr.nowFunc = func() time.Time { return now }
	tr.aliveRefreshInterval = 120 * time.Second

	tr.ProcessWithUserConns(
		map[int][2]int64{1: {100, 200}},
		map[int]map[string]bool{1: {"198.51.100.7": true}},
		map[int]int{1: 10},
		10,
	)

	first := tr.FlushAliveIPs()
	if len(first[1]) != 1 || first[1][0] != "198.51.100.7" {
		t.Fatalf("first flush = %#v, want user 1 IP", first)
	}

	// Within refresh interval: unchanged IP set returns nil.
	now = now.Add(60 * time.Second)
	if second := tr.FlushAliveIPs(); second != nil {
		t.Fatalf("flush at +60s = %#v, want nil", second)
	}

	// At refresh interval (+120s total): non-empty IP set is re-emitted to keep panel TTL fresh.
	now = now.Add(60 * time.Second)
	refreshed := tr.FlushAliveIPs()
	if len(refreshed[1]) != 1 || refreshed[1][0] != "198.51.100.7" {
		t.Fatalf("refresh flush at +120s = %#v, want user 1 IP", refreshed)
	}

	// After all connections drain to zero: returns non-nil empty map once, then stays nil even after +120s.
	tr.ProcessWithUserConns(map[int][2]int64{}, map[int]map[string]bool{}, map[int]int{}, 0)
	drained := tr.FlushAliveIPs()
	if drained == nil || len(drained) != 0 {
		t.Fatalf("drain flush = %#v, want empty non-nil map", drained)
	}
	now = now.Add(300 * time.Second)
	if idle := tr.FlushAliveIPs(); idle != nil {
		t.Fatalf("idle flush after drain = %#v, want nil", idle)
	}
}

func TestFlushAliveIPs_DedupSameIP(t *testing.T) {
	tr := New()
	aliveIPs := map[int]map[string]bool{
		1: {"1.1.1.1": true},
	}
	tr.Process(map[int][2]int64{1: {100, 200}}, aliveIPs, 2)

	flushed := tr.FlushAliveIPs()
	if len(flushed[1]) != 1 {
		t.Errorf("expected 1 IP, got %d", len(flushed[1]))
	}
}

func TestHasTraffic(t *testing.T) {
	tr := New()
	if tr.HasTraffic() {
		t.Error("new tracker should not have traffic")
	}

	tr.Process(map[int][2]int64{1: {100, 200}}, nil, 1)
	if !tr.HasTraffic() {
		t.Error("should have traffic after process")
	}

	tr.FlushTraffic()
	if tr.HasTraffic() {
		t.Error("should not have traffic after flush")
	}
}

func TestProcess_NoTrafficDelta(t *testing.T) {
	tr := New()

	tr.Process(map[int][2]int64{1: {100, 200}}, nil, 1)
	tr.FlushTraffic() // clear

	// Same values — no delta
	tr.Process(map[int][2]int64{1: {100, 200}}, nil, 1)
	if tr.HasTraffic() {
		t.Error("expected no traffic for zero delta")
	}
}

func TestTrafficAccumulation(t *testing.T) {
	tr := New()

	// Tick 1
	tr.Process(map[int][2]int64{1: {100, 200}}, nil, 1)
	// Tick 2 (cumulative 300, 500 → delta 200, 300)
	tr.Process(map[int][2]int64{1: {300, 500}}, nil, 1)
	// Tick 3 (cumulative 350, 600 → delta 50, 100)
	tr.Process(map[int][2]int64{1: {350, 600}}, nil, 1)

	flushed := tr.FlushTraffic()
	// Total: 100+200+50 = 350 upload, 200+300+100 = 600 download
	if flushed[1] != [2]int64{350, 600} {
		t.Errorf("accumulated: got %v, want [350,600]", flushed[1])
	}
}

func parseVersionNum(t *testing.T, v string) int64 {
	t.Helper()
	if idx := strings.LastIndex(v, ":"); idx >= 0 {
		v = v[idx+1:]
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		t.Fatalf("parse version %q: %v", v, err)
	}
	return n
}

func TestConnectionSnapshotSharesSampleAndVersionsClockRollback(t *testing.T) {
	tr := New()
	clock := time.Now().Add(time.Hour)
	tr.nowFunc = func() time.Time { return clock }
	tr.ProcessWithUserConns(nil, map[int]map[string]bool{1: {"198.51.100.1": true}}, map[int]int{1: 300}, 300)
	old := tr.CurrentConnectionSnapshot()
	clock = clock.Add(-time.Hour)
	tr.ProcessWithUserConns(nil, map[int]map[string]bool{}, map[int]int{}, 0)
	drained := tr.CurrentConnectionSnapshot()
	if parseVersionNum(t, old.Version) >= parseVersionNum(t, drained.Version) {
		t.Fatalf("sample versions not numerically monotonic: %s >= %s", old.Version, drained.Version)
	}
	if len(old.Alive[1]) != 1 || old.UserConns[1] != 300 || old.Online[1] != 1 {
		t.Fatalf("old sample was mutated: %+v", old)
	}
	if drained.Alive == nil || drained.UserConns == nil || len(drained.Alive) != 0 || len(drained.UserConns) != 0 {
		t.Fatalf("drain must retain explicit empty maps: %+v", drained)
	}
	old.Alive[1][0] = "mutated"
	old.UserConns[1] = 5
	if got := tr.CurrentConnectionSnapshot(); got.Version != drained.Version || len(got.Alive) != 0 {
		t.Fatalf("snapshot isolation failed: %+v", got)
	}
}

func TestFlushConnectionSnapshotSendsCountChangesWithoutIPChanges(t *testing.T) {
	tr := New()
	ips := map[int]map[string]bool{1: {"198.51.100.1": true}}
	tr.ProcessWithUserConns(nil, ips, map[int]int{1: 1}, 1)
	first := tr.FlushConnectionSnapshot()
	if first.Alive == nil || first.UserConns[1] != 1 {
		t.Fatalf("missing initial sample: %+v", first)
	}
	if got := tr.FlushConnectionSnapshot(); got.Alive != nil {
		t.Fatal("unchanged state should not be re-emitted")
	}
	tr.ProcessWithUserConns(nil, ips, map[int]int{1: 300}, 300)
	got := tr.FlushConnectionSnapshot()
	if got.Alive == nil || got.UserConns[1] != 300 || got.Version == first.Version {
		t.Fatalf("missed concurrency-only change: %+v", got)
	}
	tr.MarkAliveDirty()
	if retry := tr.FlushConnectionSnapshot(); retry.Version != got.Version || retry.UserConns[1] != 300 {
		t.Fatalf("retry must use same immutable sample: %+v", retry)
	}
	tr.ProcessWithUserConns(nil, map[int]map[string]bool{}, map[int]int{}, 0)
	if empty := tr.FlushConnectionSnapshot(); empty.Alive == nil || empty.UserConns == nil || len(empty.UserConns) != 0 {
		t.Fatalf("lost explicit drain: %+v", empty)
	}
}

func TestSnapshotEpochSeedsInitialAndSubsequentSamples(t *testing.T) {
	tr := New()
	if err := tr.SetSnapshotEpoch("7"); err != nil {
		t.Fatal(err)
	}
	if got := tr.CurrentConnectionSnapshot(); !strings.HasPrefix(got.Version, "7:") {
		t.Fatalf("initial sample lacks boot epoch: %+v", got)
	}
	tr.ProcessWithUserConns(nil, map[int]map[string]bool{}, map[int]int{}, 0)
	if got := tr.CurrentConnectionSnapshot(); !strings.HasPrefix(got.Version, "7:") {
		t.Fatalf("processed sample lacks boot epoch: %+v", got)
	}
	for _, invalid := range []string{"0", "01", "bad", "1:2"} {
		if err := tr.SetSnapshotEpoch(invalid); err == nil {
			t.Fatalf("accepted invalid epoch %q", invalid)
		}
	}
}

func TestSnapshotVersionPositiveOnZeroNegativeAndMaxClock(t *testing.T) {
	for _, tc := range []struct {
		name  string
		clock time.Time
	}{
		{name: "zero_unix", clock: time.Unix(0, 0)},
		{name: "negative_unix", clock: time.Unix(-3600, 0)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tr := newWithNow(func() time.Time { return tc.clock })
			initSnap := tr.CurrentConnectionSnapshot()
			v0 := parseVersionNum(t, initSnap.Version)
			if v0 != 1 {
				t.Fatalf("initial version = %d, want 1", v0)
			}
			tr.ProcessWithUserConns(nil, map[int]map[string]bool{}, map[int]int{}, 0)
			v1 := parseVersionNum(t, tr.CurrentConnectionSnapshot().Version)
			if v1 != 2 {
				t.Fatalf("first process version = %d, want 2", v1)
			}
			tr.ProcessWithUserConns(nil, map[int]map[string]bool{}, map[int]int{}, 0)
			v2 := parseVersionNum(t, tr.CurrentConnectionSnapshot().Version)
			if v2 != 3 {
				t.Fatalf("second process version = %d, want 3", v2)
			}
		})
	}

	// Guard against int64 overflow at math.MaxInt64.
	tr := New()
	tr.lastSnapshotVersion = math.MaxInt64
	tr.nowFunc = func() time.Time { return time.Unix(0, 0) }
	tr.ProcessWithUserConns(nil, map[int]map[string]bool{}, map[int]int{}, 0)
	vMax := parseVersionNum(t, tr.CurrentConnectionSnapshot().Version)
	if vMax != math.MaxInt64 {
		t.Fatalf("version at MaxInt64 overflowed to %d, want %d", vMax, int64(math.MaxInt64))
	}
}

func TestInitialEmptySnapshotAlignedWithUserConnsHash(t *testing.T) {
	tr := New()
	cur := tr.CurrentConnectionSnapshot()
	if cur.Alive == nil || cur.UserConns == nil || len(cur.Alive) != 0 || len(cur.UserConns) != 0 {
		t.Fatalf("initial snapshot should have explicit empty maps: %+v", cur)
	}
	// Without any changes or MarkAliveDirty, FlushConnectionSnapshot must not emit
	// a spurious partial snapshot before the first sample.
	if got := tr.FlushConnectionSnapshot(); got.Alive != nil {
		t.Fatalf("expected nil flush on untouched initial tracker, got %+v", got)
	}
	// When marked dirty (e.g. WS reconnect), it must emit a complete empty snapshot
	// including non-nil userConns.
	tr.MarkAliveDirty()
	dirty := tr.FlushConnectionSnapshot()
	if dirty.Alive == nil || dirty.UserConns == nil || len(dirty.Alive) != 0 || len(dirty.UserConns) != 0 {
		t.Fatalf("dirty initial flush must include complete empty maps: %+v", dirty)
	}
}

func TestFlushConnectionSnapshotRefreshesWhenOnlyUserConnsNonEmpty(t *testing.T) {
	now := time.Unix(1700000000, 0)
	tr := newWithNow(func() time.Time { return now })
	tr.aliveRefreshInterval = 120 * time.Second

	// User has active connections but no IP (e.g. non-IP source).
	tr.ProcessWithUserConns(nil, map[int]map[string]bool{}, map[int]int{7: 3}, 3)
	first := tr.FlushConnectionSnapshot()
	if first.Alive == nil || first.UserConns[7] != 3 {
		t.Fatalf("first flush = %+v, want userConns[7]=3", first)
	}

	now = now.Add(60 * time.Second)
	if mid := tr.FlushConnectionSnapshot(); mid.Alive != nil {
		t.Fatalf("flush at +60s = %+v, want unchanged nil", mid)
	}

	now = now.Add(60 * time.Second)
	refreshed := tr.FlushConnectionSnapshot()
	if refreshed.Alive == nil || refreshed.UserConns[7] != 3 {
		t.Fatalf("refresh at +120s must re-emit non-empty userConns, got %+v", refreshed)
	}

	// Once both aliveIPs and userConns drain, stop periodic refresh.
	tr.ProcessWithUserConns(nil, map[int]map[string]bool{}, map[int]int{}, 0)
	drained := tr.FlushConnectionSnapshot()
	if drained.Alive == nil || len(drained.UserConns) != 0 {
		t.Fatalf("drain flush = %+v, want explicit empty", drained)
	}
	now = now.Add(300 * time.Second)
	if idle := tr.FlushConnectionSnapshot(); idle.Alive != nil {
		t.Fatalf("idle after drain should not periodically refresh, got %+v", idle)
	}
}
