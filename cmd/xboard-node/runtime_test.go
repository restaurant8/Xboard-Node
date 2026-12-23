package main

import (
	"math"
	"runtime/debug"
	"testing"

	"github.com/cedar2025/xboard-node/internal/config"
)

func TestRuntimeConfigReloadRestoresBaseline(t *testing.T) {
	// Runtime knobs are process-wide. Keep the test serial and restore both
	// the live settings and the saved startup values on exit.
	originalGC := debug.SetGCPercent(100)
	originalLimit := debug.SetMemoryLimit(math.MaxInt64)
	savedGC, savedLimit := initGOGC, initMemLimit
	t.Cleanup(func() {
		debug.SetGCPercent(originalGC)
		debug.SetMemoryLimit(originalLimit)
		initGOGC, initMemLimit = savedGC, savedLimit
	})
	for _, tc := range []struct {
		name, env string
		gc        int
		limit     int64
	}{
		{"default", "", 100, math.MaxInt64},
		{"custom", "60", 60, 768 << 20},
		{"disabled GC", "off", -1, 1 << 30},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("GOGC", tc.env)
			debug.SetGCPercent(tc.gc)
			debug.SetMemoryLimit(tc.limit)
			captureRuntimeBaseline()
			check := func(gc int, limit int64) {
				t.Helper()
				gotGC := debug.SetGCPercent(100)
				debug.SetGCPercent(gotGC)
				if gotLimit := debug.SetMemoryLimit(-1); gotGC != gc || gotLimit != limit {
					t.Fatalf("GOGC=%d GOMEMLIMIT=%d, want %d and %d", gotGC, gotLimit, gc, limit)
				}
			}
			check(tc.gc, tc.limit)
			for _, next := range []config.RuntimeConfig{
				{SysctlProfile: "highbw"},
				{SysctlProfile: "auto", GoGCPercent: -1},
			} {
				applyRuntimeConfig(config.RuntimeConfig{SysctlProfile: "lowmem", GoGCPercent: 75, GoMemLimit: "450MiB"})
				check(75, 450<<20)
				applyRuntimeConfig(next)
				check(tc.gc, tc.limit)
			}
		})
	}
}
