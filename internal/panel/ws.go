package panel

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/url"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/cedar2025/xboard-node/internal/nlog"
	"github.com/cedar2025/xboard-node/internal/selfupdate"
	"github.com/gorilla/websocket"
)

// WSEvent types
const (
	WSEventSyncSettings  = "sync.settings"
	WSEventPullUsers     = "sync.users.pull"
	WSEventSyncConfig    = "sync.config"
	WSEventSyncUsers     = "sync.users"
	WSEventSyncUserDelta = "sync.user.delta"
	WSEventSyncDevices   = "sync.devices"   // panel → node: global device state
	WSEventSyncNodes     = "sync.nodes"     // panel → machine: node list changed
	WSEventReportDevices = "report.devices" // node → panel: report device snapshot
	WSEventNodeUpgrade   = "node.upgrade"   // panel → node/machine: self-update command
	WSEventNodeRestart   = "node.restart"   // panel → node/machine: restart process
)

const (
	defaultWSReadTimeout  = 180 * time.Second
	defaultWSCloseTimeout = 2 * time.Second
)

// WSEvent is a parsed data event delivered to the service layer.
type WSEvent struct {
	Settings    *BaseConfig
	Type        string
	Config      *NodeConfig
	Users       []User
	DeltaAction string // "add" or "remove" (only for sync.user.delta)
	DeltaUsers  []User // users affected by the delta

	// Device sync fields
	DeviceUsers map[int][]string // userID -> IPs (for sync.devices)
	NodeID      int

	// Machine node discovery fields (for sync.nodes)
	Nodes []MachineNode
}

// WSStatusChange notifies the service when WS connectivity changes.
type WSStatusChange struct {
	Connected bool
}

// wsMessage is the JSON envelope for all WS messages.
type wsMessage struct {
	Event     string          `json:"event"`
	Data      json.RawMessage `json:"data,omitempty"`
	Timestamp int64           `json:"timestamp,omitempty"`
}

// Payload structures for data events.
type syncConfigPayload struct {
	BaseConfig *BaseConfig `json:"base_config"`
	Config     NodeConfig  `json:"config"`
	Timestamp  int64       `json:"timestamp"`
	NodeID     int         `json:"node_id"`
}

type syncUsersPayload struct {
	Users     []User `json:"users"`
	Timestamp int64  `json:"timestamp"`
	NodeID    int    `json:"node_id"`
}

type syncUserDeltaPayload struct {
	Action    string `json:"action"`
	Users     []User `json:"users"`
	Timestamp int64  `json:"timestamp"`
	NodeID    int    `json:"node_id"`
}

// deviceIPList is a user's device IP list that tolerates both JSON encodings
// the panel may emit:
//   - array form:  ["1.2.3.4", "5.6.7.8"]
//   - object form: {"0":"1.2.3.4","2":"5.6.7.8"}
//
// The object form appears in multi-node setups: when the same client IP is seen
// through several nodes, the panel's array_unique() leaves non-sequential keys,
// which PHP's json_encode renders as an object instead of an array. Plain
// decoding into []string would fail on those users.
type deviceIPList []string

func (d *deviceIPList) UnmarshalJSON(data []byte) error {
	// Fast path: proper array.
	var arr []string
	if err := json.Unmarshal(data, &arr); err == nil {
		*d = arr
		return nil
	}
	// Fallback: object keyed by index; keep the values, drop the keys.
	var obj map[string]string
	if err := json.Unmarshal(data, &obj); err != nil {
		return err
	}
	out := make([]string, 0, len(obj))
	for _, ip := range obj {
		out = append(out, ip)
	}
	*d = out
	return nil
}

// syncDevicesPayload carries global device state from panel.
// PHP encodes an empty associative array as [] on older panels.
type deviceUserMap map[int]deviceIPList

func (m *deviceUserMap) UnmarshalJSON(data []byte) error {
	if len(data) > 0 && data[0] == '[' {
		var items []json.RawMessage
		if err := json.Unmarshal(data, &items); err != nil {
			return err
		}
		if len(items) > 0 {
			return fmt.Errorf("expected keyed device map")
		}
		*m = make(deviceUserMap)
		return nil
	}
	return json.Unmarshal(data, (*map[int]deviceIPList)(m))
}

type syncDevicesPayload struct {
	Users     deviceUserMap `json:"users"`
	Timestamp int64         `json:"timestamp"`
	NodeID    int           `json:"node_id"`
}

// syncNodesPayload carries the updated node list for a machine.
type syncNodesPayload struct {
	Nodes []MachineNode `json:"nodes"`
}

// WSClientConfig holds WebSocket client tuning options.
type WSClientConfig struct {
	StatusInterval   time.Duration
	HandshakeTimeout time.Duration
	BackoffInitial   time.Duration
	BackoffMax       time.Duration
	MachineID        int
	InstanceID       string
}

// WSClient connects to the panel's Workerman WS server using native WebSocket.
// Authentication is done via query parameters (token + node_id) during the
// WebSocket handshake — no separate auth step needed.
type WSClient struct {
	wsURL    string // base WS URL, e.g. ws://panel.example.com:8076
	token    string
	nodeID   int
	onEvent  func(WSEvent)
	onStatus func(WSStatusChange)
	onPing   func() map[string]interface{}

	cfg WSClientConfig

	connected atomic.Bool

	// writeCh allows sending messages from outside the connect loop.
	// It is set in connect() and cleared on disconnect. Accessed from multiple
	// goroutines (the connect loop vs. external Send* callers), so it is stored
	// atomically to avoid a data race on the field itself.
	writeCh atomic.Pointer[chan wsMessage]

	// Optional timeout overrides for tests; zero uses defaultWSReadTimeout / defaultWSCloseTimeout.
	readTimeout  time.Duration
	closeTimeout time.Duration
}

func (w *WSClient) effectiveReadTimeout() time.Duration {
	if w.readTimeout > 0 {
		return w.readTimeout
	}
	return defaultWSReadTimeout
}

func (w *WSClient) effectiveCloseTimeout() time.Duration {
	if w.closeTimeout > 0 {
		return w.closeTimeout
	}
	return defaultWSCloseTimeout
}

func redactWSURL(u *url.URL) string {
	if u == nil {
		return ""
	}
	redacted := *u
	q := redacted.Query()
	if q.Has("token") {
		q.Set("token", "***")
		redacted.RawQuery = q.Encode()
	}
	return redacted.String()
}

// NewWSClient creates a new WebSocket client.
// wsURL is the base WebSocket URL (e.g. "ws://panel.example.com:8076").
// token and nodeID are used for authentication via query parameters.
func NewWSClient(wsURL string, token string, nodeID int, cfg WSClientConfig, onEvent func(WSEvent), onStatus func(WSStatusChange), onPing func() map[string]interface{}) *WSClient {
	// Apply defaults
	if cfg.StatusInterval == 0 {
		cfg.StatusInterval = 10 * time.Second
	}
	if cfg.HandshakeTimeout == 0 {
		cfg.HandshakeTimeout = 15 * time.Second
	}
	if cfg.BackoffInitial == 0 {
		cfg.BackoffInitial = time.Second
	}
	if cfg.BackoffMax == 0 {
		cfg.BackoffMax = 60 * time.Second
	}
	return &WSClient{
		wsURL:    wsURL,
		token:    token,
		nodeID:   nodeID,
		cfg:      cfg,
		onEvent:  onEvent,
		onStatus: onStatus,
		onPing:   onPing,
	}
}

func (w *WSClient) IsConnected() bool { return w.connected.Load() }

func (w *WSClient) notifyStatus(connected bool) {
	if w.onStatus != nil {
		w.onStatus(WSStatusChange{Connected: connected})
	}
}

// Run connects and reconnects until ctx is cancelled.
func (w *WSClient) Run(ctx context.Context) {
	backoff := w.cfg.BackoffInitial
	for {
		start := time.Now()
		err := w.connect(ctx)

		wasConnected := w.connected.Swap(false)
		if wasConnected {
			w.notifyStatus(false)
		}

		if err != nil {
			nlog.Core().Warn("ws disconnected", "error", err)
			if !wasConnected {
				w.notifyStatus(false)
			}
		}

		select {
		case <-ctx.Done():
			return
		default:
		}

		// Reset backoff if the connection was up for a meaningful duration.
		if time.Since(start) > 2*time.Minute {
			backoff = w.cfg.BackoffInitial
		}

		// Apply exponential backoff with jitter to prevent thundering herd.
		jitter := time.Duration(rand.Int63n(int64(backoff / 5)))
		wait := backoff + jitter

		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		if backoff < w.cfg.BackoffMax {
			backoff = min(backoff*2, w.cfg.BackoffMax)
		}
	}
}

func (w *WSClient) connect(ctx context.Context) error {
	u, err := url.Parse(w.wsURL)
	if err != nil {
		return fmt.Errorf("invalid websocket URL (%T)", err)
	}
	q := u.Query()
	q.Set("token", w.token)
	q.Set("users_pull", "1")
	if w.cfg.MachineID > 0 {
		q.Set("machine_id", strconv.Itoa(w.cfg.MachineID))
		if w.cfg.InstanceID != "" && w.cfg.InstanceID != "machine-"+strconv.Itoa(w.cfg.MachineID) {
			q.Set("instance_id", w.cfg.InstanceID)
		}
	} else {
		q.Set("node_id", strconv.Itoa(w.nodeID))
		if w.cfg.InstanceID != "" {
			q.Set("instance_id", w.cfg.InstanceID)
		}
	}
	u.RawQuery = q.Encode()

	nlog.Core().Debug("ws connecting", "url", redactWSURL(u))

	dialer := websocket.Dialer{
		HandshakeTimeout: w.cfg.HandshakeTimeout,
	}
	conn, _, err := dialer.DialContext(ctx, u.String(), nil)
	if err != nil {
		return fmt.Errorf("websocket dial failed (%T)", err)
	}
	defer conn.Close()

	conn.SetReadLimit(10 << 20) // 10MB max message size

	// Read first message — expect auth.success or error. Bound this read so a
	// server that completes the WS handshake but never sends an app message
	// can't wedge the client here forever.
	conn.SetReadDeadline(time.Now().Add(w.cfg.HandshakeTimeout))
	var firstMsg wsMessage
	if err := conn.ReadJSON(&firstMsg); err != nil {
		return fmt.Errorf("read auth response: %w", err)
	}
	readTimeout := w.effectiveReadTimeout()
	_ = conn.SetReadDeadline(time.Now().Add(readTimeout))
	conn.SetPingHandler(func(appData string) error {
		_ = conn.SetReadDeadline(time.Now().Add(readTimeout))
		err := conn.WriteControl(websocket.PongMessage, []byte(appData), time.Now().Add(5*time.Second))
		if err == websocket.ErrCloseSent {
			return nil
		}
		return err
	})
	conn.SetPongHandler(func(string) error {
		_ = conn.SetReadDeadline(time.Now().Add(readTimeout))
		return nil
	})
	nlog.Core().Debug("ws recv", "event", firstMsg.Event, "bytes", len(firstMsg.Data))

	if firstMsg.Event == "error" {
		return fmt.Errorf("websocket authentication failed")
	}

	// writeCh decouples data collection from network I/O. Store it BEFORE
	// advertising connected=true / notifying status callbacks so immediate
	// sends triggered by reconnect handlers can enqueue safely.
	writeCh := make(chan wsMessage, 16)
	w.writeCh.Store(&writeCh)
	defer w.writeCh.Store(nil)

	if firstMsg.Event != "auth.success" {
		// It might be a data event already (server pushed sync before auth.success)
		// Process it and continue
		w.connected.Store(true)
		w.notifyStatus(true)
		w.handleMessage(firstMsg)
	} else {
		w.connected.Store(true)
		w.notifyStatus(true)
	}

	// Ping interval: send pong responses to server pings.
	// We also use this timer to trigger periodic status pushes.
	reportTicker := time.NewTicker(w.cfg.StatusInterval)
	defer reportTicker.Stop()

	errCh := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			_ = conn.SetReadDeadline(time.Now().Add(readTimeout))
			var msg wsMessage
			if err := conn.ReadJSON(&msg); err != nil {
				select {
				case errCh <- err:
				default:
				}
				return
			}
			nlog.Core().Debug("ws recv", "event", msg.Event, "bytes", len(msg.Data))
			w.handleMessage(msg)
			if msg.Event == "ping" {
				select {
				case writeCh <- wsMessage{Event: "pong"}:
				default:
					nlog.Core().Warn("ws write channel full, skipping pong")
				}
			}
		}
	}()

	for {
		select {
		case <-ctx.Done():
			_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
			_ = conn.WriteMessage(websocket.CloseMessage,
				websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
			closeTimer := time.NewTimer(w.effectiveCloseTimeout())
			select {
			case <-done:
				closeTimer.Stop()
			case <-closeTimer.C:
				_ = conn.Close()
				<-done
			}
			return nil

		case err := <-errCh:
			return fmt.Errorf("read: %w", err)

		case <-reportTicker.C:
			// Send periodic node.status via WebSocket
			if w.onPing != nil {
				msg := wsMessage{Event: "node.status"}
				if stats := w.onPing(); stats != nil {
					data, _ := json.Marshal(stats)
					msg.Data = data
					msg.Timestamp = time.Now().Unix()
				}
				select {
				case writeCh <- msg:
				default:
					nlog.Core().Warn("ws write channel full, skipping status push (network slow?)")
				}
			}

		case msg := <-writeCh:
			// Perform the actual network write asynchronously in this loop.
			nlog.Core().Debug("ws send", "event", msg.Event, "bytes", len(msg.Data))
			conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := conn.WriteJSON(msg); err != nil {
				return fmt.Errorf("write: %w", err)
			}
		}
	}
}

func (w *WSClient) handleMessage(msg wsMessage) {
	switch msg.Event {
	case "ping":
		// Server ping — handled by the pong timer reset above
		nlog.Core().Debug("ws received ping")

	case "auth.success":
		nlog.Core().Debug("ws auth confirmed")

	case WSEventSyncConfig, WSEventSyncSettings, WSEventPullUsers:
		w.handleDataEvent(msg)

	case WSEventSyncUsers:
		w.handleDataEvent(msg)

	case WSEventSyncUserDelta:
		w.handleDataEvent(msg)

	case WSEventSyncDevices:
		w.handleDataEvent(msg)

	case WSEventSyncNodes:
		w.handleDataEvent(msg)

	case WSEventNodeUpgrade:
		w.handleUpgrade(msg)

	case WSEventNodeRestart:
		w.handleRestart(msg)

	default:
		nlog.Core().Debug("ws unknown event", "event", msg.Event)
	}
}

// handleUpgrade processes a panel-issued node.upgrade command. The upgrade is a
// host/process-level operation (it replaces the binary and restarts the systemd
// service), so it is handled here at the single WS choke point rather than per
// node. selfupdate.Apply guards against concurrent upgrades within the process.
func (w *WSClient) handleUpgrade(msg wsMessage) {
	var cmd selfupdate.Command
	if len(msg.Data) > 0 {
		if err := json.Unmarshal(msg.Data, &cmd); err != nil {
			nlog.Core().Warn("ws: cannot decode upgrade payload", "error_type", fmt.Sprintf("%T", err))
			return
		}
	}
	nlog.Core().Info("ws received node.upgrade command", "version", cmd.Version, "request_id", cmd.RequestID)
	go selfupdate.Apply(w, cmd)
}

// handleRestart processes a panel-issued node.restart command: it restarts the
// host process (systemd relaunches it). Like the upgrade, this is a
// process-level action handled once here at the WS choke point.
func (w *WSClient) handleRestart(msg wsMessage) {
	var cmd struct {
		RequestID string `json:"request_id"`
	}
	if len(msg.Data) > 0 {
		if err := json.Unmarshal(msg.Data, &cmd); err != nil {
			nlog.Core().Warn("ws: cannot decode restart payload", "error_type", fmt.Sprintf("%T", err))
			return
		}
	}
	nlog.Core().Info("ws received node.restart command", "request_id", cmd.RequestID)
	go selfupdate.Restart(w, cmd.RequestID)
}

func (w *WSClient) handleDataEvent(msg wsMessage) {
	var event WSEvent
	event.Type = msg.Event

	// Helper to unmarshal and decode with weak Typing
	decodeData := func(data []byte, target interface{}) error {
		var raw map[string]interface{}
		if err := json.Unmarshal(data, &raw); err != nil {
			return err
		}
		return decodeWeakRaw(raw, target)
	}

	switch msg.Event {
	case WSEventSyncSettings, WSEventPullUsers:
		var p struct {
			NodeID   int         `json:"node_id"`
			Settings *BaseConfig `json:"base_config"`
		}
		if msg.Event != WSEventPullUsers || (len(msg.Data) > 0 && string(msg.Data) != "[]") {
			if err := json.Unmarshal(msg.Data, &p); err != nil {
				nlog.Core().Warn("invalid ws refresh event", "event", msg.Event)
				return
			}
		}
		event.NodeID = p.NodeID
		event.Settings = p.Settings
	case WSEventSyncConfig:
		nlog.Core().Debug("ws sync config event received")
		var p syncConfigPayload
		if err := decodeData(msg.Data, &p); err != nil {
			nlog.Core().Warn("ws: cannot decode config payload", "error_type", fmt.Sprintf("%T", err))
			return
		}
		if p.Config.Protocol == "" {
			nlog.Core().Warn("ws: config payload missing protocol")
			return
		}
		if p.BaseConfig != nil {
			p.Config.BaseConfig = *p.BaseConfig
		}
		event.Config = &p.Config
		if p.NodeID > 0 {
			event.NodeID = p.NodeID
		} else if p.Config.NodeID > 0 {
			event.NodeID = p.Config.NodeID
		}

	case WSEventSyncUsers:
		nlog.Core().Debug("ws sync users event received")
		var p syncUsersPayload
		if err := decodeData(msg.Data, &p); err != nil {
			nlog.Core().Warn("ws: cannot decode users payload", "error_type", fmt.Sprintf("%T", err))
			return
		}
		if p.Users == nil {
			nlog.Core().Warn("ws: users payload missing")
			return
		}
		event.Users = p.Users
		event.NodeID = p.NodeID

	case WSEventSyncUserDelta:
		nlog.Core().Debug("ws sync user delta event received")
		var p syncUserDeltaPayload
		if err := decodeData(msg.Data, &p); err != nil {
			nlog.Core().Warn("ws: cannot decode user delta payload", "error_type", fmt.Sprintf("%T", err))
			return
		}
		if p.Action == "" {
			nlog.Core().Warn("ws: user delta payload missing action")
			return
		}
		if len(p.Users) == 0 {
			nlog.Core().Warn("ws: user delta payload has no users")
			return
		}
		event.DeltaAction = p.Action
		event.DeltaUsers = p.Users
		event.NodeID = p.NodeID

	case WSEventSyncDevices:
		nlog.Core().Debug("ws sync devices event received")
		var p syncDevicesPayload
		// Decode with the standard library (not decodeData/mapstructure): only
		// encoding/json invokes deviceIPList.UnmarshalJSON, which tolerates the
		// object-form IP lists the panel emits in multi-node setups. mapstructure's
		// weak typing would instead wrap such an object into a single-element slice
		// and fail with "expected string, got map".
		if err := json.Unmarshal(msg.Data, &p); err != nil {
			nlog.Core().Warn("ws: cannot decode devices payload", "error_type", fmt.Sprintf("%T", err))
			return
		}
		if p.Users == nil {
			return
		}
		event.DeviceUsers = make(map[int][]string, len(p.Users))
		for uid, ips := range p.Users {
			event.DeviceUsers[uid] = ips
		}
		event.NodeID = p.NodeID

	case WSEventSyncNodes:
		nlog.Core().Info("ws sync nodes event received (machine node list changed)")
		var p syncNodesPayload
		if err := decodeData(msg.Data, &p); err != nil {
			nlog.Core().Warn("ws: cannot decode nodes payload", "error_type", fmt.Sprintf("%T", err))
			return
		}
		event.Nodes = p.Nodes
	}

	w.onEvent(event)
}

// SendDeviceReport sends local device snapshot (and optional per-user active
// TCP+UDP connection counts) to panel via WS.
// Returns false if WS is disconnected or the outbound write queue is full.
func (w *WSClient) SendDeviceReport(devices map[int][]string, userConns map[int]int, snapshotVersion ...string) bool {
	return w.SendDeviceReportForNode(0, devices, userConns, snapshotVersion...)
}

// SendDeviceReportForNode sends a device report tagged with a specific node_id.
// nodeID == 0 omits the field (legacy single-node mode).
func (w *WSClient) SendDeviceReportForNode(nodeID int, devices map[int][]string, userConns map[int]int, snapshotVersion ...string) bool {
	if !w.connected.Load() {
		return false
	}

	hasVersion := len(snapshotVersion) > 0 && snapshotVersion[0] != ""

	var payload interface{}
	if nodeID > 0 || userConns != nil || hasVersion {
		if devices == nil {
			devices = map[int][]string{}
		}
		wrapped := map[string]interface{}{
			"devices": devices,
		}
		if nodeID > 0 {
			wrapped["node_id"] = nodeID
		}
		if hasVersion {
			wrapped["snapshot_version"] = snapshotVersion[0]
		}
		if userConns != nil {
			uc := make(map[string]int, len(userConns))
			for uid, count := range userConns {
				if count > 0 {
					uc[strconv.Itoa(uid)] = count
				}
			}
			wrapped["user_conns"] = uc
		}
		payload = wrapped
	} else {
		payload = devices
	}

	d, err := json.Marshal(payload)
	if err != nil {
		return false
	}
	msg := wsMessage{
		Event:     WSEventReportDevices,
		Data:      d,
		Timestamp: time.Now().Unix(),
	}

	chp := w.writeCh.Load()
	if chp == nil {
		return false
	}
	select {
	case *chp <- msg:
		return true
	default:
		nlog.Core().Warn("ws write channel full, skipping device report")
		return false
	}
}

// SendNodeStatus sends a node.status event with the given node_id (machine mode).
func (w *WSClient) SendNodeStatus(nodeID int, stats map[string]interface{}) {
	if !w.connected.Load() || stats == nil {
		return
	}
	if nodeID > 0 {
		stats["node_id"] = nodeID
	}
	data, _ := json.Marshal(stats)
	msg := wsMessage{
		Event:     "node.status",
		Data:      data,
		Timestamp: time.Now().Unix(),
	}
	chp := w.writeCh.Load()
	if chp == nil {
		return
	}
	select {
	case *chp <- msg:
	default:
		nlog.Core().Warn("ws write channel full, skipping node status")
	}
}

// SendRaw sends a raw message to the panel via WebSocket.
func (w *WSClient) SendRaw(event string, data json.RawMessage) {
	_ = w.TrySendRaw(event, data)
}

// TrySendRaw sends a raw message and reports whether it was enqueued.
func (w *WSClient) TrySendRaw(event string, data json.RawMessage) bool {
	if !w.connected.Load() {
		return false
	}

	msg := wsMessage{
		Event:     event,
		Data:      data,
		Timestamp: time.Now().Unix(),
	}

	chp := w.writeCh.Load()
	if chp == nil {
		return false
	}
	select {
	case *chp <- msg:
		return true
	default:
		nlog.Core().Warn("ws write channel full, skipping raw message", "event", event)
		return false
	}
}
