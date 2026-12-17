package panel

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/nlog"
	"github.com/cedar2025/xboard-node/internal/report"
	"github.com/go-viper/mapstructure/v2"
)

var (
	trafficMapPool = sync.Pool{New: func() interface{} { return make(map[string][2]int64) }}
	aliveMapPool   = sync.Pool{New: func() interface{} { return make(map[string][]string) }}
	onlineMapPool  = sync.Pool{New: func() interface{} { return make(map[string]int) }}
)

// Client communicates with the Xboard panel API.
// When machineID > 0 the client uses machine-level authentication
// (machine_id + token) instead of the legacy (token + node_type) scheme.
type Client struct {
	baseURL          string
	token            string
	nodeID           int
	nodeType         string
	machineID        int
	instanceID       string
	snapshotSession  string
	snapshotEpochSet atomic.Bool
	httpClient       *http.Client

	etagMu                           sync.Mutex
	configGeneration, userGeneration uint64
	configETag                       string
	userETag                         string

	apiSuccess atomic.Uint64
	apiFailure atomic.Uint64
}

// stableInstanceID derives a restart-stable identity for this node process so
// multi-instance deployments sharing a node_id sum cleanly without causing
// temporary double-counting when a single instance restarts.
func stableInstanceID(cfg config.PanelConfig) string {
	if env := strings.TrimSpace(os.Getenv("XBOARD_INSTANCE_ID")); env != "" {
		return env
	}
	if cfg.MachineID > 0 {
		return "machine-" + strconv.Itoa(cfg.MachineID)
	}
	host := ""
	if b, err := os.ReadFile("/etc/machine-id"); err == nil {
		host = strings.TrimSpace(string(b))
	}
	if host == "" {
		if h, err := os.Hostname(); err == nil {
			host = strings.TrimSpace(h)
		}
	}
	if host == "" {
		var rnd [8]byte
		if _, err := rand.Read(rnd[:]); err == nil {
			return "ephemeral-" + hex.EncodeToString(rnd[:])
		}
		return ""
	}
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s:%d:%s", host, cfg.NodeID, cfg.NodeType)))
	return hex.EncodeToString(sum[:8])
}

// NewClient creates a new panel API client.
func NewClient(cfg config.PanelConfig) *Client {
	return &Client{
		baseURL:         strings.TrimRight(cfg.URL, "/"),
		token:           cfg.Token,
		nodeID:          cfg.NodeID,
		nodeType:        cfg.NodeType,
		machineID:       cfg.MachineID,
		instanceID:      stableInstanceID(cfg),
		snapshotSession: rand.Text(),
		httpClient: &http.Client{
			Timeout: 30 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        10,
				MaxIdleConnsPerHost: 10,
				IdleConnTimeout:     90 * time.Second,
			},
		},
	}
}

// ForNode returns a new client bound to a specific node_id, sharing the
// same base URL, auth, instance identity and HTTP transport. ETags and metric counters start fresh.
func (c *Client) ForNode(nodeID int) *Client {
	return &Client{
		baseURL:         c.baseURL,
		token:           c.token,
		nodeID:          nodeID,
		nodeType:        c.nodeType,
		machineID:       c.machineID,
		instanceID:      c.instanceID,
		snapshotSession: rand.Text(),
		httpClient:      c.httpClient,
	}
}

// InstanceID returns the restart-stable instance identifier used to bucket
// per-instance connection and device reports on the panel across HTTP and WS.
func (c *Client) InstanceID() string {
	return c.instanceID
}

// ResetConfigETag clears the cached config ETag so the next GetConfig call
// returns a full response instead of 304. Used by machine mode after a
// pre-fetch to probe the transport type.
func (c *Client) ResetConfigETag() {
	c.etagMu.Lock()
	defer c.etagMu.Unlock()
	c.configGeneration++
	c.configETag = ""
}

// Handshake calls the new v2 API to get WS config + initial data in one shot.
func (c *Client) Handshake() (*HandshakeResponse, error) {
	return c.HandshakeContext(context.Background(), true)
}

// DiscoverHandshake probes panel handshake metadata (such as WebSocket
// availability) without registering or consuming a snapshot_session boot epoch.
func (c *Client) DiscoverHandshake() (*HandshakeResponse, error) {
	return c.HandshakeContext(context.Background(), false)
}

func (c *Client) HandshakeContext(ctx context.Context, registerSession bool) (*HandshakeResponse, error) {
	payload := map[string]interface{}{"instance_id": c.instanceID}
	if registerSession && !c.snapshotEpochSet.Load() {
		payload["snapshot_session"] = c.snapshotSession
	}
	c.injectAuth(payload)
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("encode handshake: %w", err)
	}
	resp, err := c.doRequestContext(ctx, "POST", "/api/v2/server/handshake", body, "")
	if err != nil {
		return nil, fmt.Errorf("handshake: %w", err)
	}
	defer drainAndClose(resp.Body)

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("handshake status %d", resp.StatusCode)
	}

	var hs HandshakeResponse
	if err := json.NewDecoder(resp.Body).Decode(&hs); err != nil {
		return nil, fmt.Errorf("decode handshake: %w", err)
	}
	if registerSession && hs.SnapshotEpoch != "" {
		c.snapshotEpochSet.Store(true)
	}
	return &hs, nil
}

// Report sends consolidated traffic + alive + status data to the panel.
// The optional metrics map allows the node to submit richer telemetry
// (active connections, per-core CPU, GC stats, limiter hits, etc.)
// without changing the core schema of status.
func (c *Client) Report(reportID string, traffic map[int][2]int64, trafficStats []report.TrafficStat, alive map[int][]string, online map[int]int, userConns map[int]int,
	cpu float64, mem, swap, disk [2]uint64,
	metrics map[string]interface{},
	snapshotVersion ...string,
) error {
	return c.ReportAt(context.Background(), 0, reportID, traffic, trafficStats, alive, online, userConns, cpu, mem, swap, disk, metrics, snapshotVersion...)
}

// ReportAt keeps the original billing time when retrying a report.
func (c *Client) ReportAt(ctx context.Context, recordAt int64, reportID string, traffic map[int][2]int64, trafficStats []report.TrafficStat, alive map[int][]string, online map[int]int, userConns map[int]int,
	cpu float64, mem, swap, disk [2]uint64,
	metrics map[string]interface{},
	snapshotVersion ...string,
) error {
	payload := make(map[string]interface{})
	if len(snapshotVersion) > 0 && snapshotVersion[0] != "" {
		payload["snapshot_version"] = snapshotVersion[0]
	}

	if c.instanceID != "" {
		payload["instance_id"] = c.instanceID
	}

	if reportID != "" && (len(traffic) > 0 || len(trafficStats) > 0) {
		payload["report_id"] = reportID
		if recordAt > 0 {
			payload["record_at"] = recordAt
		}
	}

	if len(traffic) > 0 {
		t := trafficMapPool.Get().(map[string][2]int64)
		for uid, d := range traffic {
			t[strconv.Itoa(uid)] = d
		}
		payload["traffic"] = t
		defer func() {
			for k := range t {
				delete(t, k)
			}
			trafficMapPool.Put(t)
		}()
	}

	if len(trafficStats) > 0 {
		payload["traffic_stats"] = trafficStats
	}

	if alive != nil {
		a := aliveMapPool.Get().(map[string][]string)
		for uid, ips := range alive {
			a[strconv.Itoa(uid)] = ips
		}
		payload["alive"] = a
		defer func() {
			for k := range a {
				delete(a, k)
			}
			aliveMapPool.Put(a)
		}()
	}

	if len(online) > 0 {
		o := onlineMapPool.Get().(map[string]int)
		for uid, count := range online {
			o[strconv.Itoa(uid)] = count
		}
		payload["online"] = o
		defer func() {
			for k := range o {
				delete(o, k)
			}
			onlineMapPool.Put(o)
		}()
	}

	// Send user_conns whenever non-nil (including empty map {}) so the panel
	// distinguishes "reported 0 active connections" from legacy nodes that do
	// not report per-user concurrency at all.
	if userConns != nil {
		uc := make(map[string]int, len(userConns))
		for uid, count := range userConns {
			if count > 0 {
				uc[strconv.Itoa(uid)] = count
			}
		}
		payload["user_conns"] = uc
	}

	status := map[string]interface{}{
		"cpu":  cpu,
		"mem":  map[string]interface{}{"total": mem[0], "used": mem[1]},
		"swap": map[string]interface{}{"total": swap[0], "used": swap[1]},
		"disk": map[string]interface{}{"total": disk[0], "used": disk[1]},
	}
	payload["status"] = status

	if len(metrics) > 0 {
		payload["metrics"] = metrics
	}

	return c.postJSONContext(ctx, "/api/v2/server/report", payload)
}

// decodeWeakRaw decodes an interface (from JSON map) into a struct using weak type conversion.
func decodeWeakRaw(input map[string]interface{}, output interface{}) error {
	config := &mapstructure.DecoderConfig{
		Metadata:         nil,
		Result:           output,
		WeaklyTypedInput: true,
		TagName:          "json",
		DecodeHook: mapstructure.ComposeDecodeHookFunc(
			func(f, t reflect.Type, v interface{}) (interface{}, error) {
				// Handle []interface{} -> StringOrArray
				if t == reflect.TypeOf(StringOrArray("")) && f.Kind() == reflect.Slice {
					arr, _ := v.([]interface{})
					var strs []string
					for _, x := range arr {
						if s, ok := x.(string); ok {
							strs = append(strs, s)
						}
					}
					return StringOrArray(strings.Join(strs, "\n")), nil
				}
				return v, nil
			},
			mapstructure.StringToSliceHookFunc(","),
		),
	}
	decoder, _ := mapstructure.NewDecoder(config)
	return decoder.Decode(input)
}

// configPath returns the API path for config fetching.
// Machine mode uses the v2 endpoint; legacy mode uses the v1 UniProxy endpoint.
func (c *Client) configPath() string {
	if c.machineID > 0 {
		return "/api/v2/server/config"
	}
	return "/api/v1/server/UniProxy/config"
}

// userPath returns the API path for user fetching.
func (c *Client) userPath() string {
	if c.machineID > 0 {
		return "/api/v2/server/user"
	}
	return "/api/v1/server/UniProxy/user"
}

// GetConfig fetches node configuration. Returns nil if not modified (304).
func (c *Client) GetConfig() (*NodeConfig, error) {
	return c.GetConfigContext(context.Background())
}

func (c *Client) GetConfigContext(ctx context.Context) (*NodeConfig, error) {
	c.etagMu.Lock()
	c.configGeneration++
	generation, tag := c.configGeneration, c.configETag
	c.etagMu.Unlock()
	resp, err := c.doRequestContext(ctx, "GET", c.configPath(), nil, tag)
	if err != nil {
		return nil, fmt.Errorf("get config: %w", err)
	}
	defer drainAndClose(resp.Body)

	if resp.StatusCode == http.StatusNotModified {
		return nil, nil
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("status %d", resp.StatusCode)
	}

	var raw map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&raw); err != nil {
		return nil, fmt.Errorf("decode raw config: %w", err)
	}

	var cfg NodeConfig
	// Use mapstructure for weak type conversion (string -> int, bool -> string, etc.)
	if err := decodeWeakRaw(raw, &cfg); err != nil {
		return nil, fmt.Errorf("invalid panel config (%T)", err)
	}

	// Basic validation
	if cfg.Protocol == "" {
		return nil, fmt.Errorf("invalid config: missing protocol")
	}

	c.etagMu.Lock()
	if generation == c.configGeneration {
		c.configETag = resp.Header.Get("ETag")
	}
	c.etagMu.Unlock()
	return &cfg, nil
}

// GetUsers fetches available users. Returns nil if not modified (304).
func (c *Client) GetUsers() ([]User, error) {
	return c.GetUsersContext(context.Background())
}

func (c *Client) GetUsersContext(ctx context.Context) ([]User, error) {
	c.etagMu.Lock()
	c.userGeneration++
	generation, tag := c.userGeneration, c.userETag
	c.etagMu.Unlock()
	resp, err := c.doRequestContext(ctx, "GET", c.userPath(), nil, tag)
	if err != nil {
		return nil, fmt.Errorf("get users: %w", err)
	}
	defer drainAndClose(resp.Body)

	if resp.StatusCode == http.StatusNotModified {
		return nil, nil
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("status %d", resp.StatusCode)
	}

	var usersResp UsersResponse
	if err := json.NewDecoder(resp.Body).Decode(&usersResp); err != nil {
		return nil, fmt.Errorf("decode: %w", err)
	}

	if usersResp.Users == nil {
		return nil, fmt.Errorf("invalid response: missing users collection")
	}
	// Empty snapshots require repeated positive confirmation from the panel.
	c.etagMu.Lock()
	if generation == c.userGeneration {
		c.userETag = ""
		if len(usersResp.Users) > 0 {
			c.userETag = resp.Header.Get("ETag")
		}
	}
	c.etagMu.Unlock()
	return usersResp.Users, nil
}

// PushTraffic submits per-user traffic data
func (c *Client) PushTraffic(data map[int][2]int64) error {
	if len(data) == 0 {
		return nil
	}
	payload := make(map[string]interface{}, len(data))
	for uid, traffic := range data {
		payload[strconv.Itoa(uid)] = traffic
	}
	return c.postJSON("/api/v1/server/UniProxy/push", payload)
}

// PushAlive submits online user IPs
func (c *Client) PushAlive(data map[int][]string) error {
	if len(data) == 0 {
		return nil
	}
	payload := make(map[string]interface{}, len(data))
	for uid, ips := range data {
		payload[strconv.Itoa(uid)] = ips
	}
	return c.postJSON("/api/v1/server/UniProxy/alive", payload)
}

// PushStatus submits system status to the panel
func (c *Client) PushStatus(cpu float64, mem, swap, disk [2]uint64) error {
	payload := map[string]interface{}{
		"cpu":  cpu,
		"mem":  map[string]interface{}{"total": mem[0], "used": mem[1]},
		"swap": map[string]interface{}{"total": swap[0], "used": swap[1]},
		"disk": map[string]interface{}{"total": disk[0], "used": disk[1]},
	}
	return c.postJSON("/api/v1/server/UniProxy/status", payload)
}

// ResetETags clears cached ETags, forcing full responses
func (c *Client) ResetETags() {
	c.etagMu.Lock()
	defer c.etagMu.Unlock()
	c.configGeneration++
	c.userGeneration++
	c.configETag = ""
	c.userETag = ""
}

// GetMachineNodes fetches the list of active nodes bound to this machine.
func (c *Client) GetMachineNodes() (*MachineNodesResponse, error) {
	return c.GetMachineNodesContext(context.Background())
}

func (c *Client) GetMachineNodesContext(ctx context.Context) (*MachineNodesResponse, error) {
	resp, err := c.doRequestContext(ctx, "POST", "/api/v2/server/machine/nodes", nil, "")
	if err != nil {
		return nil, fmt.Errorf("get machine nodes: %w", err)
	}
	defer drainAndClose(resp.Body)

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("machine nodes status %d", resp.StatusCode)
	}

	var out MachineNodesResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("decode machine nodes: %w", err)
	}
	return &out, nil
}

// ReportMachineStatus sends machine-level load metrics to the panel.
// netIn/netOut are bytes/sec; negative values mean "unavailable" (first sample).
func (c *Client) ReportMachineStatus(ctx context.Context, cpu float64, mem, swap, disk [2]uint64, netIn, netOut float64, meta map[string]interface{}) error {
	payload := map[string]interface{}{
		"cpu":  cpu,
		"mem":  map[string]interface{}{"total": mem[0], "used": mem[1]},
		"swap": map[string]interface{}{"total": swap[0], "used": swap[1]},
		"disk": map[string]interface{}{"total": disk[0], "used": disk[1]},
	}
	if netIn >= 0 && netOut >= 0 {
		payload["net"] = map[string]interface{}{"in_speed": netIn, "out_speed": netOut}
	}
	// Build identity for the panel's backend-management UI. Version is a
	// process-level fact, so it rides on the machine (one process) status.
	if len(meta) > 0 {
		payload["meta"] = meta
	}
	return c.postJSONContext(ctx, "/api/v2/server/machine/status", payload)
}

// injectAuth writes authentication fields into a payload map.
func (c *Client) injectAuth(m map[string]interface{}) {
	m["token"] = c.token
	if c.machineID > 0 {
		m["machine_id"] = c.machineID
		if c.nodeID > 0 {
			m["node_id"] = c.nodeID
		}
	} else {
		m["node_id"] = c.nodeID
		if c.nodeType != "" {
			m["node_type"] = c.nodeType
		}
	}
}

// authQuery builds URL query parameters for GET requests.
func (c *Client) authQuery() url.Values {
	q := url.Values{}
	q.Set("token", c.token)
	if c.machineID > 0 {
		q.Set("machine_id", strconv.Itoa(c.machineID))
		if c.nodeID > 0 {
			q.Set("node_id", strconv.Itoa(c.nodeID))
		}
	} else {
		q.Set("node_id", strconv.Itoa(c.nodeID))
		if c.nodeType != "" {
			q.Set("node_type", c.nodeType)
		}
	}
	return q
}

// postJSON marshals a map payload (with auth fields injected) and POSTs it.
func (c *Client) postJSON(path string, payload map[string]interface{}) error {
	return c.postJSONContext(context.Background(), path, payload)
}
func (c *Client) postJSONContext(ctx context.Context, path string, payload map[string]interface{}) error {
	c.injectAuth(payload)

	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal: %w", err)
	}

	resp, err := c.doRequestContext(ctx, "POST", path, body, "")
	if err != nil {
		return fmt.Errorf("post %s: %w", path, err)
	}
	defer drainAndClose(resp.Body)

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("status %d", resp.StatusCode)
	}
	// Note: success/failure is already counted in doRequest based on the HTTP
	// status, so we must not increment apiSuccess again here (would double-count).
	return nil
}

func (c *Client) doRequestContext(ctx context.Context, method, path string, body []byte, ifNoneMatch string) (*http.Response, error) {
	fullURL := c.baseURL + path

	var bodyReader io.Reader
	if method == "GET" {
		fullURL += "?" + c.authQuery().Encode()
	} else if body != nil {
		bodyReader = bytes.NewReader(body)
	} else {
		authOnly := make(map[string]interface{})
		c.injectAuth(authOnly)
		merged, _ := json.Marshal(authOnly)
		bodyReader = bytes.NewReader(merged)
	}

	req, err := http.NewRequestWithContext(ctx, method, fullURL, bodyReader)
	if err != nil {
		return nil, fmt.Errorf("invalid panel request (%T)", err)
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if ifNoneMatch != "" {
		req.Header.Set("If-None-Match", ifNoneMatch)
	}

	nlog.Core().Debug("panel request", "method", method, "path", path)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		c.apiFailure.Add(1)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("panel transport failure (%T)", err)
	}

	if resp.StatusCode >= 200 && resp.StatusCode < 400 {
		c.apiSuccess.Add(1)
	} else {
		c.apiFailure.Add(1)
	}

	nlog.Core().Debug("panel response", "method", method, "path", path, "status", resp.StatusCode)
	return resp, nil
}

// drainAndClose reads any remaining bytes and closes the body. Fully draining
// the body (not just the first 512B) is what lets the HTTP transport reuse the
// underlying TCP connection; a partial drain leaves larger responses unreusable.
// Panel responses are small and from a trusted endpoint, so an unbounded drain
// is safe here.
func drainAndClose(body io.ReadCloser) {
	io.Copy(io.Discard, body)
	body.Close()
}

// APIMetrics holds aggregated API call statistics.
type APIMetrics struct {
	Success uint64
	Failure uint64
}

// SnapshotMetrics returns a snapshot of API metrics.
func (c *Client) SnapshotMetrics() APIMetrics {
	return APIMetrics{
		Success: c.apiSuccess.Load(),
		Failure: c.apiFailure.Load(),
	}
}
