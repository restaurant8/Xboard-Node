package panel

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// fakeWSServer simulates a minimal Workerman-style WS server for testing.
// It authenticates via token/node_id query params, sends auth.success, then
// delivers the provided events and handles pongs until the client disconnects.
func fakeWSServer(t *testing.T, events []wsMessage) *httptest.Server {
	t.Helper()
	upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}

	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Validate query params
		q := r.URL.Query()
		if q.Get("token") == "" || q.Get("node_id") == "" {
			http.Error(w, "missing auth params", http.StatusUnauthorized)
			return
		}

		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Logf("upgrade error: %v", err)
			return
		}
		defer conn.Close()

		// Send auth.success
		if err := conn.WriteJSON(wsMessage{Event: "auth.success"}); err != nil {
			return
		}

		// Send test events
		for _, evt := range events {
			time.Sleep(50 * time.Millisecond)
			if err := conn.WriteJSON(evt); err != nil {
				return
			}
		}

		// Handle pongs/messages until connection closes
		for {
			var msg wsMessage
			if err := conn.ReadJSON(&msg); err != nil {
				return
			}
			if msg.Event == "pong" {
				// Client pong — acknowledged
			}
		}
	}))
}

func TestWSClient_ConnectAndReceiveDataEvents(t *testing.T) {
	configPayload := syncConfigPayload{
		Config:    NodeConfig{Protocol: "vless", ServerPort: 443},
		Timestamp: 1234,
	}
	usersPayload := syncUsersPayload{
		Users:     []User{{ID: 1, UUID: "abc", SpeedLimit: 100, DeviceLimit: 3}},
		Timestamp: 1235,
	}

	configData, _ := json.Marshal(configPayload)
	usersData, _ := json.Marshal(usersPayload)

	events := []wsMessage{
		{Event: WSEventSyncConfig, Data: configData},
		{Event: WSEventSyncUsers, Data: usersData},
	}
	server := fakeWSServer(t, events)
	defer server.Close()

	host := strings.TrimPrefix(server.URL, "http://")

	var mu sync.Mutex
	var received []WSEvent

	ws := NewWSClient("ws://"+host, "test-token", 1, WSClientConfig{}, func(event WSEvent) {
		mu.Lock()
		received = append(received, event)
		mu.Unlock()
	}, nil, func() map[string]interface{} { return nil })

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	go ws.Run(ctx)

	// Wait for events
	deadline := time.After(1500 * time.Millisecond)
	for {
		mu.Lock()
		n := len(received)
		mu.Unlock()
		if n >= 2 {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("timed out waiting for events, got %d", n)
		case <-time.After(50 * time.Millisecond):
		}
	}

	mu.Lock()
	defer mu.Unlock()

	if len(received) != 2 {
		t.Fatalf("expected 2 events, got %d", len(received))
	}

	// Verify config event
	if received[0].Type != WSEventSyncConfig {
		t.Errorf("event[0].Type = %q, want %q", received[0].Type, WSEventSyncConfig)
	}
	if received[0].Config == nil {
		t.Fatal("event[0].Config is nil")
	}
	if received[0].Config.Protocol != "vless" {
		t.Errorf("config.Protocol = %q, want %q", received[0].Config.Protocol, "vless")
	}
	if received[0].Config.ServerPort != 443 {
		t.Errorf("config.ServerPort = %d, want 443", received[0].Config.ServerPort)
	}

	// Verify users event
	if received[1].Type != WSEventSyncUsers {
		t.Errorf("event[1].Type = %q, want %q", received[1].Type, WSEventSyncUsers)
	}
	if len(received[1].Users) != 1 {
		t.Fatalf("expected 1 user, got %d", len(received[1].Users))
	}
	if received[1].Users[0].UUID != "abc" {
		t.Errorf("user.UUID = %q, want %q", received[1].Users[0].UUID, "abc")
	}

	if !ws.IsConnected() {
		t.Error("expected IsConnected() = true while server is running")
	}
}

func TestWSClient_ReconnectOnDisconnect(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}

	var mu sync.Mutex
	connectCount := 0

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}

		mu.Lock()
		connectCount++
		count := connectCount
		mu.Unlock()

		// Send auth.success
		conn.WriteJSON(wsMessage{Event: "auth.success"})

		// Close immediately on first connection to trigger reconnect
		if count == 1 {
			conn.Close()
			return
		}

		// Keep second connection alive
		for {
			var msg wsMessage
			if err := conn.ReadJSON(&msg); err != nil {
				return
			}
		}
	}))
	defer server.Close()

	host := strings.TrimPrefix(server.URL, "http://")
	ws := NewWSClient("ws://"+host, "reconnect-token", 1, WSClientConfig{}, func(WSEvent) {}, nil, func() map[string]interface{} { return nil })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	go ws.Run(ctx)

	// Wait for reconnection
	deadline := time.After(4 * time.Second)
	for {
		mu.Lock()
		n := connectCount
		mu.Unlock()
		if n >= 2 {
			break
		}
		select {
		case <-deadline:
			mu.Lock()
			t.Fatalf("expected at least 2 connections, got %d", connectCount)
			mu.Unlock()
		case <-time.After(100 * time.Millisecond):
		}
	}

	if !ws.IsConnected() {
		t.Error("expected IsConnected() = true after reconnect")
	}
}

func TestWSClient_FallbackWhenNoServer(t *testing.T) {
	ws := NewWSClient("ws://127.0.0.1:19999", "fallback-token", 1, WSClientConfig{}, func(WSEvent) {}, nil, func() map[string]interface{} { return nil })

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	go ws.Run(ctx)

	time.Sleep(500 * time.Millisecond)
	if ws.IsConnected() {
		t.Error("expected IsConnected() = false when no server")
	}
}

func TestWSClient_UserDeltaEvent(t *testing.T) {
	deltaPayload := syncUserDeltaPayload{
		Action:    "add",
		Users:     []User{{ID: 42, UUID: "delta-uuid"}},
		Timestamp: 1236,
	}
	deltaData, _ := json.Marshal(deltaPayload)

	events := []wsMessage{
		{Event: WSEventSyncUserDelta, Data: deltaData},
	}
	server := fakeWSServer(t, events)
	defer server.Close()

	host := strings.TrimPrefix(server.URL, "http://")

	var mu sync.Mutex
	var received []WSEvent

	ws := NewWSClient("ws://"+host, "delta-token", 1, WSClientConfig{}, func(event WSEvent) {
		mu.Lock()
		received = append(received, event)
		mu.Unlock()
	}, nil, func() map[string]interface{} { return nil })

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	go ws.Run(ctx)

	deadline := time.After(1500 * time.Millisecond)
	for {
		mu.Lock()
		n := len(received)
		mu.Unlock()
		if n >= 1 {
			break
		}
		select {
		case <-deadline:
			t.Fatal("timed out waiting for delta event")
		case <-time.After(50 * time.Millisecond):
		}
	}

	mu.Lock()
	defer mu.Unlock()

	if received[0].Type != WSEventSyncUserDelta {
		t.Errorf("event.Type = %q, want %q", received[0].Type, WSEventSyncUserDelta)
	}
	if received[0].DeltaAction != "add" {
		t.Errorf("event.DeltaAction = %q, want %q", received[0].DeltaAction, "add")
	}
	if len(received[0].DeltaUsers) != 1 || received[0].DeltaUsers[0].ID != 42 {
		t.Errorf("unexpected DeltaUsers: %+v", received[0].DeltaUsers)
	}
}

func TestDeviceReportKeepsVersionForSingleAndMultiplexedNodes(t *testing.T) {
	for _, nodeID := range []int{0, 7} {
		ws := NewWSClient("ws://localhost", "test", 1, WSClientConfig{}, nil, nil, nil)
		ch := make(chan wsMessage, 1)
		ws.writeCh.Store(&ch)
		ws.connected.Store(true)
		const version = "7:1800000000000000001"
		if !ws.SendDeviceReportForNode(nodeID, map[int][]string{}, map[int]int{}, version) {
			t.Fatal("send failed")
		}
		msg := <-ch
		var data map[string]interface{}
		if err := json.Unmarshal(msg.Data, &data); err != nil {
			t.Fatal(err)
		}
		if data["snapshot_version"] != version {
			t.Fatalf("version lost: %#v", data)
		}
		for _, key := range []string{"devices", "user_conns"} {
			m, ok := data[key].(map[string]interface{})
			if !ok || len(m) != 0 {
				t.Fatalf("lost empty %s: %#v", key, data)
			}
		}
		if nodeID > 0 && data["node_id"] != float64(nodeID) {
			t.Fatalf("lost node id: %#v", data)
		}
	}
}

func TestWSClient_WriteChReadyOnStatusConnectedCallback(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}
	recvCh := make(chan wsMessage, 4)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		if err := conn.WriteJSON(wsMessage{Event: "auth.success"}); err != nil {
			return
		}
		for {
			var msg wsMessage
			if err := conn.ReadJSON(&msg); err != nil {
				return
			}
			recvCh <- msg
		}
	}))
	defer server.Close()

	host := strings.TrimPrefix(server.URL, "http://")
	sentOK := make(chan bool, 1)
	var ws *WSClient
	ws = NewWSClient("ws://"+host, "tok", 1, WSClientConfig{StatusInterval: time.Hour}, func(WSEvent) {}, func(st WSStatusChange) {
		if st.Connected {
			ok := ws.SendDeviceReport(map[int][]string{1: {"198.51.100.1"}}, map[int]int{1: 2}, "1:100")
			select {
			case sentOK <- ok:
			default:
			}
		}
	}, nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go ws.Run(ctx)

	select {
	case ok := <-sentOK:
		if !ok {
			t.Fatal("SendDeviceReport returned false inside onStatus(Connected=true) callback (writeCh not initialized yet)")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for connected callback")
	}

	select {
	case msg := <-recvCh:
		if msg.Event != WSEventReportDevices {
			t.Fatalf("event = %q, want %q", msg.Event, WSEventReportDevices)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("server did not receive device report enqueued from connected callback")
	}
}

func TestWSClient_ReadDeadlineDisconnectsSilentPeer(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}
	var connects atomic.Int32
	doneSrv := make(chan struct{})
	defer close(doneSrv)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		connects.Add(1)
		_ = conn.WriteJSON(wsMessage{Event: "auth.success"})
		// Stay completely silent (simulates half-open peer) until test ends.
		<-doneSrv
	}))
	defer server.Close()

	host := strings.TrimPrefix(server.URL, "http://")
	ws := NewWSClient("ws://"+host, "tok", 1, WSClientConfig{
		StatusInterval: time.Hour,
		BackoffInitial: 50 * time.Millisecond,
		BackoffMax:     100 * time.Millisecond,
	}, func(WSEvent) {}, nil, nil)
	ws.readTimeout = 120 * time.Millisecond

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	go ws.Run(ctx)

	deadline := time.Now().Add(2500 * time.Millisecond)
	for connects.Load() < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("expected reconnect after silent read timeout, connects=%d", connects.Load())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestWSClient_CancelCloseDoesNotHangOnUnresponsivePeer(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}
	connected := make(chan struct{}, 1)
	releasePeer := make(chan struct{})
	defer close(releasePeer)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.WriteJSON(wsMessage{Event: "auth.success"})
		// Never read or echo Close frame.
		<-releasePeer
	}))
	defer server.Close()

	host := strings.TrimPrefix(server.URL, "http://")
	ws := NewWSClient("ws://"+host, "tok", 1, WSClientConfig{StatusInterval: time.Hour}, func(WSEvent) {}, func(st WSStatusChange) {
		if st.Connected {
			select {
			case connected <- struct{}{}:
			default:
			}
		}
	}, nil)
	ws.closeTimeout = 100 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		ws.Run(ctx)
	}()

	select {
	case <-connected:
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatal("timed out waiting for connection")
	}

	cancel()
	select {
	case <-runDone:
	case <-time.After(1500 * time.Millisecond):
		t.Fatal("WSClient.Run hung waiting for close handshake on unresponsive peer")
	}
}

func TestWSClient_RedactWSURLMasksToken(t *testing.T) {
	u, err := url.Parse("wss://panel.example.com:8076/ws?token=super-secret-key&node_id=42&instance_id=inst-1")
	if err != nil {
		t.Fatal(err)
	}
	redacted := redactWSURL(u)
	if strings.Contains(redacted, "super-secret-key") {
		t.Fatalf("redacted URL still leaks token: %s", redacted)
	}
	parsed, err := url.Parse(redacted)
	if err != nil {
		t.Fatalf("parse redacted URL: %v", err)
	}
	if parsed.Query().Get("token") != "***" {
		t.Fatalf("token = %q, want ***", parsed.Query().Get("token"))
	}
	if parsed.Query().Get("node_id") != "42" || parsed.Query().Get("instance_id") != "inst-1" {
		t.Fatalf("non-secret params altered: %s", redacted)
	}
}

func TestSendDeviceReportEmptyVersionAndNilDevices(t *testing.T) {
	ws := NewWSClient("ws://localhost", "test", 1, WSClientConfig{}, nil, nil, nil)
	ch := make(chan wsMessage, 4)
	ws.writeCh.Store(&ch)
	ws.connected.Store(true)

	// Single-node with nil userConns and empty snapshotVersion must use flat legacy format.
	if !ws.SendDeviceReportForNode(0, map[int][]string{1: {"1.1.1.1"}}, nil, "") {
		t.Fatal("flat send failed")
	}
	msg := <-ch
	var flat map[string][]string
	if err := json.Unmarshal(msg.Data, &flat); err != nil {
		t.Fatalf("expected flat device map, got %s: %v", string(msg.Data), err)
	}
	if len(flat["1"]) != 1 || flat["1"][0] != "1.1.1.1" {
		t.Fatalf("unexpected flat payload: %#v", flat)
	}

	// Wrapped payload with nil devices must default "devices" to {} instead of null.
	if !ws.SendDeviceReportForNode(0, nil, map[int]int{}, "1:5") {
		t.Fatal("wrapped send failed")
	}
	msg = <-ch
	var wrapped map[string]interface{}
	if err := json.Unmarshal(msg.Data, &wrapped); err != nil {
		t.Fatal(err)
	}
	devMap, ok := wrapped["devices"].(map[string]interface{})
	if !ok || len(devMap) != 0 {
		t.Fatalf("wrapped devices = %#v, want empty object {}", wrapped["devices"])
	}
	if wrapped["snapshot_version"] != "1:5" {
		t.Fatalf("snapshot_version = %#v, want 1:5", wrapped["snapshot_version"])
	}
}
