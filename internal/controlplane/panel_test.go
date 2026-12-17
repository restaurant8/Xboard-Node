package controlplane

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/cedar2025/xboard-node/internal/config"
	panelapi "github.com/cedar2025/xboard-node/internal/panel"
)

func TestPanelControlPlaneInitialRejectsInvalidCustomOutbounds(t *testing.T) {
	server := newPanelTestServer(`{"protocol":"shadowsocks","server_port":8388,"custom_outbounds":[{"tag":"proxy","protocol":"socks","proxy_tag":"missing","settings":{"server":"2.2.2.2","server_port":1080}}]}`)
	defer server.Close()

	cp := NewPanelControlPlane(config.PanelConfig{URL: server.URL, Token: "token", NodeID: 1}, config.WSConfig{}, config.KernelConfig{Type: "singbox"})
	_, err := cp.Initial(context.Background(), nil, nil, nil)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if !strings.Contains(err.Error(), `initial config normalize: validate custom outbounds: custom_outbounds[0].proxy_tag references unknown outbound "missing"`) {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestPanelControlPlanePollRejectsInvalidCustomOutbounds(t *testing.T) {
	server := newPanelTestServer(`{"protocol":"shadowsocks","server_port":8388,"custom_outbounds":[{"tag":"proxy","protocol":"socks","proxy_tag":"missing","settings":{"server":"2.2.2.2","server_port":1080}}]}`)
	defer server.Close()

	cp := NewPanelControlPlane(config.PanelConfig{URL: server.URL, Token: "token", NodeID: 1}, config.WSConfig{}, config.KernelConfig{Type: "singbox"})
	_, err := cp.Poll(context.Background())
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if !strings.Contains(err.Error(), `poll config normalize: validate custom outbounds: custom_outbounds[0].proxy_tag references unknown outbound "missing"`) {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestPanelControlPlanePollHandlesNotModifiedSnapshots(t *testing.T) {
	var configCalls atomic.Int32
	var userCalls atomic.Int32
	server := newPanelNotModifiedTestServer(&configCalls, &userCalls)
	defer server.Close()

	cp := NewPanelControlPlane(config.PanelConfig{URL: server.URL, Token: "token", NodeID: 1}, config.WSConfig{}, config.KernelConfig{Type: "singbox"})

	first, err := cp.Poll(context.Background())
	if err != nil {
		t.Fatalf("first poll error: %v", err)
	}
	if first.Config == nil {
		t.Fatal("expected config on first poll")
	}
	if first.Users == nil || len(first.Users) != 1 {
		t.Fatalf("expected one user on first poll, got %#v", first.Users)
	}

	second, err := cp.Poll(context.Background())
	if err != nil {
		t.Fatalf("second poll error: %v", err)
	}
	if second.Config != nil {
		t.Fatalf("expected nil config for 304, got %#v", second.Config)
	}
	if second.Users != nil {
		t.Fatalf("expected nil users for 304, got %#v", second.Users)
	}
}

func TestTranslateWSEventRejectsInvalidCustomOutbounds(t *testing.T) {
	_, err := TranslateWSEvent(panelapi.WSEvent{
		Type: panelapi.WSEventSyncConfig,
		Config: &panelapi.NodeConfig{
			Protocol:   "shadowsocks",
			ServerPort: 8388,
			CustomOutbounds: []panelapi.OutboundConfig{
				{Tag: "proxy", Protocol: "socks", ProxyTag: "missing", Settings: map[string]any{"server": "2.2.2.2", "server_port": 1080}},
			},
		},
	}, config.KernelConfig{Type: "singbox"})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if !strings.Contains(err.Error(), `translate node config: validate custom outbounds: custom_outbounds[0].proxy_tag references unknown outbound "missing"`) {
		t.Fatalf("unexpected error: %v", err)
	}
}

func newPanelTestServer(configBody string) *httptest.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v2/server/handshake", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"websocket":{"enabled":false},"settings":{"push_interval":60,"pull_interval":60}}`))
	})
	mux.HandleFunc("/api/v1/server/UniProxy/config", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(configBody))
	})
	mux.HandleFunc("/api/v1/server/UniProxy/user", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"users":[{"id":1,"uuid":"11111111-1111-1111-1111-111111111111"}]}`))
	})
	return httptest.NewServer(mux)
}

func newPanelNotModifiedTestServer(configCalls *atomic.Int32, userCalls *atomic.Int32) *httptest.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v2/server/handshake", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"websocket":{"enabled":false},"settings":{"push_interval":60,"pull_interval":60}}`))
	})
	mux.HandleFunc("/api/v1/server/UniProxy/config", func(w http.ResponseWriter, r *http.Request) {
		if configCalls.Add(1) > 1 {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("ETag", `"config-v1"`)
		_, _ = w.Write([]byte(`{"protocol":"vmess","server_port":443}`))
	})
	mux.HandleFunc("/api/v1/server/UniProxy/user", func(w http.ResponseWriter, r *http.Request) {
		if userCalls.Add(1) > 1 {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("ETag", `"users-v1"`)
		_, _ = w.Write([]byte(`{"users":[{"id":1,"uuid":"11111111-1111-1111-1111-111111111111"}]}`))
	})
	return httptest.NewServer(mux)
}

func TestTranslateWSEventRejectsUnsupportedProtocolForKernel(t *testing.T) {
	_, err := TranslateWSEvent(panelapi.WSEvent{
		Type: panelapi.WSEventSyncConfig,
		Config: &panelapi.NodeConfig{
			Protocol:   "shadowsocks",
			ServerPort: 8388,
			CustomOutbounds: []panelapi.OutboundConfig{
				{Tag: "hy2", Protocol: "hysteria2", Settings: map[string]any{"server": "2.2.2.2", "server_port": 8443}},
			},
		},
	}, config.KernelConfig{Type: "xray"})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if !strings.Contains(err.Error(), `translate node config: validate custom outbounds: custom_outbounds[0].protocol "hysteria2" is not supported by kernel "xray"`) {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestMachineInitialDoesNotStartWithoutSuccessfulHandshake(t *testing.T) {
	var configCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v2/server/handshake" {
			http.Error(w, "temporary failure", http.StatusServiceUnavailable)
			return
		}
		configCalls.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	client := panelapi.NewClient(config.PanelConfig{URL: server.URL, Token: "token", MachineID: 7}).ForNode(1)
	cp := NewMachinePanelControlPlane(client, config.KernelConfig{Type: "singbox"}, nil, nil)
	if _, err := cp.Initial(context.Background(), nil, nil, nil); err == nil {
		t.Fatal("must retry startup instead of emitting unversioned samples after handshake failure")
	}
	if configCalls.Load() != 0 {
		t.Fatal("failed handshake must stop initialization")
	}
}

func TestPanelControlPlaneDiscoverDoesNotConsumeSnapshotSession(t *testing.T) {
	var handshakePayloads []map[string]interface{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v2/server/handshake":
			var body map[string]interface{}
			_ = json.NewDecoder(r.Body).Decode(&body)
			handshakePayloads = append(handshakePayloads, body)
			if len(handshakePayloads) == 1 {
				// Simulate an older panel without snapshot_epoch during Initial().
				_, _ = w.Write([]byte(`{"websocket":{"enabled":false},"settings":{"push_interval":60,"pull_interval":60}}`))
				return
			}
			// Later panel upgrade enables WS and supports snapshot_epoch.
			_, _ = w.Write([]byte(`{"snapshot_epoch":"4","websocket":{"enabled":true,"ws_url":"ws://127.0.0.1:8076"},"settings":{"push_interval":60,"pull_interval":60}}`))
		case "/api/v1/server/UniProxy/config":
			_, _ = w.Write([]byte(`{"protocol":"vmess","server_port":443}`))
		case "/api/v1/server/UniProxy/user":
			_, _ = w.Write([]byte(`{"users":[{"id":1,"uuid":"11111111-1111-1111-1111-111111111111"}]}`))
		}
	}))
	defer server.Close()

	cp := NewPanelControlPlane(config.PanelConfig{URL: server.URL, Token: "token", NodeID: 1}, config.WSConfig{}, config.KernelConfig{Type: "singbox"})
	if _, err := cp.Initial(context.Background(), nil, nil, nil); err != nil {
		t.Fatalf("Initial error: %v", err)
	}
	push, err := cp.Discover(context.Background(), nil, nil, nil)
	if err != nil {
		t.Fatalf("Discover error: %v", err)
	}
	if push == nil {
		t.Fatal("expected Discover to return PushClient when WS is enabled")
	}
	if len(handshakePayloads) != 2 {
		t.Fatalf("expected 2 handshakes, got %d", len(handshakePayloads))
	}
	if _, hasSession := handshakePayloads[0]["snapshot_session"]; !hasSession {
		t.Fatalf("Initial handshake should carry snapshot_session: %#v", handshakePayloads[0])
	}
	if _, hasSession := handshakePayloads[1]["snapshot_session"]; hasSession {
		t.Fatalf("Discover handshake must not send snapshot_session: %#v", handshakePayloads[1])
	}
}
