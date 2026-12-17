package main

import (
	"context"
	"errors"
	"github.com/cedar2025/xboard-node/internal/config"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func TestSimultaneousStartupFailuresDoNotBlock(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	first := make(chan error, 1)
	gate, done := make(chan struct{}), make(chan struct{})
	var group sync.WaitGroup
	for i := 0; i < 32; i++ {
		group.Add(1)
		go func() { defer group.Done(); <-gate; recordFailure(first, cancel, errors.New("startup failure")) }()
	}
	go func() { group.Wait(); close(done) }()
	close(gate)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("failure reporting blocked worker exit")
	}
	if ctx.Err() == nil || len(first) != 1 {
		t.Fatal("expected cancellation and one recorded failure")
	}
}

func TestReadinessRequiresAllNodes(t *testing.T) {
	var r readiness
	check := func(want int) {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		if w.Code != want {
			t.Errorf("status %d, expected %d", w.Code, want)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r.start(ctx, []*config.Config{{Panel: config.PanelConfig{NodeID: 1}}, {Panel: config.PanelConfig{NodeID: 2}}})
	check(503)
	r.register(func() bool { return true })
	check(503)
	r.register(func() bool { return true })
	check(200)
	cancel()
	check(503)
}
