package machine

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/panel"
)

func TestOrchestratorCleansUpNodeAfterHandshakeFailureAndRetriesOnRediscover(t *testing.T) {
	var handshakeCalls atomic.Int32
	var userCalls atomic.Int32

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v2/server/machine/nodes":
			_ = json.NewEncoder(w).Encode(panel.MachineNodesResponse{
				Nodes: []panel.MachineNode{
					{ID: 101, Type: "vless", Name: "node-101"},
				},
				BaseConfig: panel.MachineBaseConfig{
					PushInterval: 60,
					PullInterval: 60,
				},
			})
		case "/api/v2/server/handshake":
			if handshakeCalls.Add(1) == 1 {
				http.Error(w, "temporary handshake outage", http.StatusServiceUnavailable)
				return
			}
			_, _ = w.Write([]byte(`{"snapshot_epoch":"1","websocket":{"enabled":false},"settings":{"push_interval":60,"pull_interval":60}}`))
		case "/api/v2/server/config":
			_, _ = w.Write([]byte(`{"protocol":"vless","server_port":443}`))
		case "/api/v2/server/user":
			userCalls.Add(1)
			// Return zero users so Service enters its run loop without binding a real socket.
			_, _ = w.Write([]byte(`{"users":[]}`))
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer server.Close()

	cfg := &config.Config{
		Panel: config.PanelConfig{
			URL: server.URL,
		},
		Machine: &config.MachineConfig{
			MachineID: 7,
			Token:     "machine-token",
		},
		Kernel: config.KernelConfig{
			Type:      "singbox",
			ConfigDir: t.TempDir(),
		},
		Node: config.NodeConfig{
			PushInterval:         60,
			PullInterval:         60,
			TrackInterval:        10,
			DeviceReportInterval: 30,
		},
		WS: config.WSConfig{
			StatusInterval:    10,
			HandshakeTimeout:  5,
			BackoffInitial:    1,
			BackoffMax:        5,
			DiscoveryInterval: 300,
		},
	}

	orch := New(cfg)
	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		cancel()
		orch.stopAll()
	}()

	// First start: /api/v2/server/handshake returns 503 so svc.Run exits with error.
	orch.startNode(ctx, panel.MachineNode{ID: 101, Type: "vless", Name: "node-101"})

	// Wait until the failed node goroutine exits and cleans up o.nodes / mailboxes / statuses.
	deadline := time.Now().Add(5 * time.Second)
	for {
		orch.mu.Lock()
		_, stillTracked := orch.nodes[101]
		orch.mu.Unlock()
		if !stillTracked {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("failed node remained stuck in orchestrator.nodes (zombie deadlock)")
		}
		time.Sleep(10 * time.Millisecond)
	}

	if got := handshakeCalls.Load(); got != 1 {
		t.Fatalf("handshakeCalls after first attempt = %d, want 1", got)
	}

	orch.eventsMu.RLock()
	mbCount := len(orch.mailboxes)
	stCount := len(orch.statuses)
	orch.eventsMu.RUnlock()
	if mbCount != 0 || stCount != 0 {
		t.Fatalf("stale event maps retained after failed exit: mailboxes=%d statuses=%d", mbCount, stCount)
	}

	// Subsequent rediscover must be able to retry and start node 101 cleanly.
	orch.rediscover(ctx)

	deadline = time.Now().Add(5 * time.Second)
	for {
		if userCalls.Load() >= 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("node 101 did not complete initial setup after rediscover (handshakeCalls=%d, userCalls=%d)",
				handshakeCalls.Load(), userCalls.Load())
		}
		time.Sleep(10 * time.Millisecond)
	}

	orch.mu.Lock()
	h, running := orch.nodes[101]
	orch.mu.Unlock()
	if !running || h == nil {
		t.Fatal("expected node 101 handle to be active after successful rediscover retry")
	}
	select {
	case <-h.done:
		t.Fatal("node 101 exited unexpectedly after successful retry")
	default:
	}

	if got := handshakeCalls.Load(); got < 2 {
		t.Fatalf("handshakeCalls = %d, want >= 2", got)
	}
}

func TestSharedWebSocketHandshakeOnlyDiscovers(t *testing.T) {
	seen := make(chan bool, 1)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req map[string]any
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
		}
		_, registered := req["snapshot_session"]
		seen <- registered
		_ = json.NewEncoder(w).Encode(map[string]any{})
	}))
	defer ts.Close()
	orch := New(&config.Config{Panel: config.PanelConfig{URL: ts.URL}, Machine: &config.MachineConfig{MachineID: 7, Token: "fixture"}})
	orch.tryStartWS(context.Background())
	select {
	case registered := <-seen:
		if registered {
			t.Fatal("machine discovery registered a node session")
		}
	default:
		t.Fatal("discovery handshake missing")
	}
}
