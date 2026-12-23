package singbox

import (
	"context"
	"io"
	"math"
	"net"
	"net/netip"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sagernet/sing-box/adapter"
	tun "github.com/sagernet/sing-tun"
	"github.com/sagernet/sing/common/buf"
	singM "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"golang.org/x/time/rate"

	"github.com/cedar2025/xboard-node/internal/nlog"
	"github.com/cedar2025/xboard-node/internal/report"
)

// ipPool caches ipSnapshot maps to reduce allocations.
var ipPool = sync.Pool{
	New: func() interface{} {
		return make(map[string]struct{}, 16)
	},
}

const trafficStatShardCount = 64
const connShardCount = 64

type connShard struct {
	mu    sync.Mutex
	conns map[string]net.Conn
}

// maxTrafficStatEntriesPerShard caps the number of distinct destination keys a
// single shard retains between flushes. Diagnostic mode keys traffic by
// (user, srcIP, domain, dstIP, port, network, category), so a user hitting a
// very large number of distinct destinations (or an abusive scan) could
// otherwise grow these maps without bound and OOM small nodes. When a shard is
// full, new destinations for a user are folded into a per-user "other" bucket.
// Billing totals are unaffected — they come from the tracker's per-user
// counters, not from these diagnostic details.
const maxTrafficStatEntriesPerShard = 1024

type trafficStatKey struct {
	userID          int
	sourceIP        string
	mainDomain      string
	destinationIP   string
	destination     string
	destinationPort uint16
	network         string
	category        string
}

type trafficStatShard struct {
	mu    sync.Mutex
	items map[trafficStatKey][2]int64
}

// ─── Per-user statistics ────────────────────────────────────────────────────

// userStats holds per-user traffic counters and alive IP tracking.
// Traffic counters are lock-free atomics (read on every packet).
// IP tracking uses a lightweight mutex (only touched at connect/disconnect).
type userStats struct {
	upload   atomic.Int64
	download atomic.Int64

	mu        sync.RWMutex   // RWMutex for concurrent reads
	ips       map[string]int // sourceIP → refcount (number of active conns from that IP)
	connCount int            // total active connections
}

// addConn registers a new connection from sourceIP.
func (u *userStats) addConn(sourceIP string) {
	u.mu.Lock()
	u.connCount++
	if sourceIP != "" {
		u.ips[sourceIP]++
	}
	u.mu.Unlock()
}

// removeConn unregisters a connection from sourceIP.
func (u *userStats) removeConn(sourceIP string) {
	u.mu.Lock()
	u.connCount--
	if sourceIP != "" {
		u.ips[sourceIP]--
		if u.ips[sourceIP] <= 0 {
			delete(u.ips, sourceIP)
		}
	}
	u.mu.Unlock()
}

// distinctIPs returns the number of distinct IPs currently connected.
func (u *userStats) distinctIPs() int {
	u.mu.Lock()
	n := len(u.ips)
	u.mu.Unlock()
	return n
}

// ipSnapshot returns a pooled copy of the current IP set.
func (u *userStats) ipSnapshot() map[string]struct{} {
	cp := ipPool.Get().(map[string]struct{})
	for k := range cp {
		delete(cp, k)
	}
	u.mu.Lock()
	for ip := range u.ips {
		cp[ip] = struct{}{}
	}
	u.mu.Unlock()
	return cp
}

// releaseIPSnapshot returns the snapshot to pool.
// Large maps are discarded to prevent memory bloat.
func releaseIPSnapshot(m map[string]struct{}) {
	// Discard large maps to prevent pool memory bloat
	if len(m) > 64 {
		return
	}
	ipPool.Put(m)
}

// aliveIPList returns the set of alive IPs as a boolean map (for reporting).
func (u *userStats) aliveIPList() map[string]bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	if len(u.ips) == 0 {
		return nil
	}
	result := make(map[string]bool, len(u.ips))
	for ip := range u.ips {
		result[ip] = true
	}
	return result
}

// ─── ConnTracker ────────────────────────────────────────────────────────────

// ConnTracker provides per-user traffic counting, alive IP tracking, device
// limit gate-keeping, and per-user speed limiting for the sing-box kernel.
//
// Traffic reporting uses per-user counters. Only TCP force-close needs a
// connection index, sharded independently of the user lookup lock.
type ConnTracker struct {
	usersMu    sync.RWMutex
	users      map[int]*userStats // userID → stats
	uuidMap    map[string]int     // UUID → userID (for lookup in RoutedConnection)
	connShards [connShardCount]connShard
	idCounter  atomic.Int64

	// speedLimitFunc resolves a user UUID to a *rate.Limiter.
	speedLimitFunc            atomic.Pointer[func(uuid string) *rate.Limiter]
	directionalSpeedLimitFunc atomic.Pointer[func(string) (up, down *rate.Limiter)]

	// deviceLimitFunc resolves a user UUID to their device limit.
	deviceLimitFunc atomic.Pointer[func(uuid string) (int, bool)]

	// Multi-node device state from panel
	globalDevices    map[int]map[string]bool // userID → IP → exists
	globalMu         sync.RWMutex
	globalLastUpdate time.Time

	trafficStatsEnabled atomic.Bool
	trafficStatShards   [trafficStatShardCount]trafficStatShard
}

// NewConnTracker creates a tracker.
func NewConnTracker(_ int) *ConnTracker {
	tracker := &ConnTracker{
		users:         make(map[int]*userStats),
		uuidMap:       make(map[string]int),
		globalDevices: make(map[int]map[string]bool),
	}
	for i := range tracker.connShards {
		tracker.connShards[i].conns = make(map[string]net.Conn)
	}
	for i := range tracker.trafficStatShards {
		tracker.trafficStatShards[i].items = make(map[trafficStatKey][2]int64)
	}
	return tracker
}

// SetSpeedLimitFunc configures the per-user speed limit lookup.
func (t *ConnTracker) SetSpeedLimitFunc(fn func(uuid string) *rate.Limiter) {
	t.speedLimitFunc.Store(&fn)
}

func (t *ConnTracker) SetDirectionalSpeedLimitFunc(fn func(string) (up, down *rate.Limiter)) {
	t.directionalSpeedLimitFunc.Store(&fn)
}

func (t *ConnTracker) speedLimiters(uuid string) (up, down *rate.Limiter) {
	if fn := t.directionalSpeedLimitFunc.Load(); fn != nil && *fn != nil {
		return (*fn)(uuid)
	}
	if fn := t.speedLimitFunc.Load(); fn != nil && *fn != nil {
		lim := (*fn)(uuid)
		return lim, lim
	}
	return nil, nil
}

// SetDeviceLimitFunc configures the per-user device limit lookup for gate-keeping.
func (t *ConnTracker) SetDeviceLimitFunc(fn func(uuid string) (int, bool)) {
	t.deviceLimitFunc.Store(&fn)
}

func (t *ConnTracker) SetTrafficStatsEnabled(enabled bool) {
	t.trafficStatsEnabled.Store(enabled)
	if !enabled {
		t.clearTrafficStats()
	}
}

// SetUserMap replaces the UUID→userID mapping and ensures per-user stats
// structs exist for all users. Old users that are no longer present keep
// their stats until their connections drain.
func (t *ConnTracker) SetUserMap(m map[string]int) {
	t.usersMu.Lock()
	t.uuidMap = m
	valid := make(map[int]struct{}, len(m))
	for _, uid := range m {
		valid[uid] = struct{}{}
		if _, ok := t.users[uid]; !ok {
			t.users[uid] = &userStats{ips: make(map[string]int)}
		}
	}
	// Prune stats for users that are no longer present AND have no active
	// connections. Users with live connections are kept so their in-flight
	// traffic keeps being aggregated; they get pruned on a later update once
	// drained. We hold usersMu (write), so no new connection can attach to a
	// pruned userStats concurrently.
	for uid, us := range t.users {
		if _, ok := valid[uid]; ok {
			continue
		}
		us.mu.RLock()
		idle := us.connCount == 0
		us.mu.RUnlock()
		if idle {
			delete(t.users, uid)
		}
	}
	t.usersMu.Unlock()
}

// UpdateGlobalDevices syncs global device state from panel.
func (t *ConnTracker) UpdateGlobalDevices(users map[int][]string) {
	t.globalMu.Lock()
	t.globalDevices = make(map[int]map[string]bool, len(users))
	for uid, ips := range users {
		m := make(map[string]bool, len(ips))
		for _, ip := range ips {
			if addr, err := netip.ParseAddr(ip); err == nil {
				ip = addr.Unmap().String()
			}
			m[ip] = true
		}
		t.globalDevices[uid] = m
	}
	t.globalLastUpdate = time.Now()
	t.globalMu.Unlock()
	nlog.Core().Debug("global device state updated", "users", len(users))
}

func normalizeSourceIP(addr netip.Addr) string {
	if !addr.IsValid() {
		return ""
	}
	return addr.Unmap().String()
}

// ClearGlobalDevices resets global device state (on WS disconnect).
func (t *ConnTracker) ClearGlobalDevices() {
	t.globalMu.Lock()
	t.globalDevices = make(map[int]map[string]bool)
	t.globalLastUpdate = time.Time{}
	t.globalMu.Unlock()
	nlog.Core().Debug("global device state cleared")
}

// ─── adapter.ConnectionTracker ──────────────────────────────────────────────

var _ adapter.ConnectionTracker = (*ConnTracker)(nil)

// RoutedFlow is used for raw TUN forwarding during pre-match. The node
// exposes authenticated proxy inbounds only. Their TCP and UDP traffic is
// accounted for by RoutedConnection and RoutedPacketConnection below.
func (*ConnTracker) RoutedFlow(context.Context, adapter.InboundContext, adapter.Rule, adapter.Outbound) tun.FlowTracker {
	return nil
}

// RoutedConnection wraps a TCP conn to count bytes per-user, track IPs,
// and optionally rate-limit. Gate-keeps device limits at connection time.
func (t *ConnTracker) RoutedConnection(
	ctx context.Context, conn net.Conn,
	metadata adapter.InboundContext,
	_ adapter.Rule, _ adapter.Outbound,
) net.Conn {
	uuid := metadata.User
	sourceIP := normalizeSourceIP(metadata.Source.Addr)

	t.usersMu.RLock()
	uid := t.uuidMap[uuid]
	us := t.users[uid]
	t.usersMu.RUnlock()

	// Device limit gate-keeping
	if dlf := t.deviceLimitFunc.Load(); dlf != nil {
		if limit, hasLimit := (*dlf)(uuid); hasLimit {
			if t.checkDeviceGate(us, uid, sourceIP, limit) {
				nlog.Core().Info("singbox: device limit gate-keep, rejecting connection",
					"limit", limit)
				conn.Close()
				return conn
			}
		}
	}

	// Register connection
	if us != nil {
		us.addConn(sourceIP)
	}

	connID := t.nextID()

	up, down := t.speedLimiters(uuid)
	tracked := &trackedConn{
		Conn:        conn,
		tracker:     t,
		us:          us,
		userID:      uid,
		connID:      connID,
		sourceIP:    sourceIP,
		statKey:     buildTrafficStatKey(uid, sourceIP, metadata),
		upLimiter:   up,
		downLimiter: down,
		ctx:         ctx,
	}
	shard := t.connShardFor(connID)
	shard.mu.Lock()
	shard.conns[connID] = tracked
	shard.mu.Unlock()
	return tracked
}

// RoutedPacketConnection wraps UDP, which has no TCP force-close index entry.
func (t *ConnTracker) RoutedPacketConnection(
	ctx context.Context, conn N.PacketConn,
	metadata adapter.InboundContext,
	_ adapter.Rule, _ adapter.Outbound,
) N.PacketConn {
	uuid := metadata.User
	sourceIP := normalizeSourceIP(metadata.Source.Addr)

	t.usersMu.RLock()
	uid := t.uuidMap[uuid]
	us := t.users[uid]
	t.usersMu.RUnlock()

	// Device limit gate-keeping
	if dlf := t.deviceLimitFunc.Load(); dlf != nil {
		if limit, hasLimit := (*dlf)(uuid); hasLimit {
			if t.checkDeviceGate(us, uid, sourceIP, limit) {
				nlog.Core().Info("singbox: device limit gate-keep, rejecting UDP connection",
					"limit", limit)
				conn.Close()
				return conn
			}
		}
	}

	if us != nil {
		us.addConn(sourceIP)
	}

	up, down := t.speedLimiters(uuid)
	return &trackedPacketConn{
		PacketConn:  conn,
		tracker:     t,
		us:          us,
		userID:      uid,
		sourceIP:    sourceIP,
		statKey:     buildTrafficStatKey(uid, sourceIP, metadata),
		upLimiter:   up,
		downLimiter: down,
		ctx:         ctx,
	}
}

func buildTrafficStatKey(userID int, sourceIP string, metadata adapter.InboundContext) trafficStatKey {
	destination := metadata.Destination
	mainDomain := normalizeDomain(metadata.Domain)
	if mainDomain == "" {
		mainDomain = normalizeDomain(destination.Fqdn)
	}

	destinationIP := ""
	if destination.Addr.IsValid() {
		destinationIP = destination.Addr.String()
	}

	destinationValue := mainDomain
	if destinationValue == "" {
		destinationValue = destinationIP
	}
	if destinationValue == "" {
		destinationValue = destination.AddrString()
	}

	category := strings.ToLower(strings.TrimSpace(metadata.Protocol))
	if category == "" {
		if mainDomain != "" {
			category = "domain"
		} else if destinationIP != "" {
			category = "ip"
		} else {
			category = "unknown"
		}
	}

	return trafficStatKey{
		userID:          userID,
		sourceIP:        sourceIP,
		mainDomain:      mainDomain,
		destinationIP:   destinationIP,
		destination:     destinationValue,
		destinationPort: destination.Port,
		network:         strings.ToLower(strings.TrimSpace(metadata.Network)),
		category:        category,
	}
}

func normalizeDomain(value string) string {
	value = strings.ToLower(strings.TrimSpace(value))
	value = strings.TrimSuffix(value, ".")
	return value
}

func (t *ConnTracker) addTrafficStat(key trafficStatKey, upload, download int64) {
	if !t.trafficStatsEnabled.Load() || key.userID <= 0 || (upload <= 0 && download <= 0) {
		return
	}

	shard := &t.trafficStatShards[trafficStatShardIndex(key)]
	shard.mu.Lock()
	if !t.trafficStatsEnabled.Load() {
		shard.mu.Unlock()
		return
	}
	if _, exists := shard.items[key]; !exists && len(shard.items) >= maxTrafficStatEntriesPerShard {
		// Shard is full: fold this new destination into a per-user "other"
		// bucket so memory stays bounded. Keep the userID (>0 required for the
		// flush) but drop the fine-grained destination fields.
		key = trafficStatKey{userID: key.userID, category: "other"}
	}
	current := shard.items[key]
	if upload > 0 {
		current[0] += upload
	}
	if download > 0 {
		current[1] += download
	}
	shard.items[key] = current
	shard.mu.Unlock()
}

func (t *ConnTracker) FlushTrafficStats() []report.TrafficStat {
	if !t.trafficStatsEnabled.Load() {
		return nil
	}

	var stats []report.TrafficStat
	for i := range t.trafficStatShards {
		shard := &t.trafficStatShards[i]
		shard.mu.Lock()
		if len(shard.items) == 0 {
			shard.mu.Unlock()
			continue
		}
		for key, traffic := range shard.items {
			if traffic[0] <= 0 && traffic[1] <= 0 {
				continue
			}
			mainDomain := key.mainDomain
			stats = append(stats, report.TrafficStat{
				UserID:          key.userID,
				SourceIP:        key.sourceIP,
				DestinationIP:   key.destinationIP,
				Destination:     key.destination,
				DestinationPort: key.destinationPort,
				Network:         key.network,
				Category:        key.category,
				MainDomain:      &mainDomain,
				U:               traffic[0],
				D:               traffic[1],
			})
			delete(shard.items, key)
		}
		shard.mu.Unlock()
	}
	return stats
}

func (t *ConnTracker) clearTrafficStats() {
	for i := range t.trafficStatShards {
		shard := &t.trafficStatShards[i]
		shard.mu.Lock()
		for key := range shard.items {
			delete(shard.items, key)
		}
		shard.mu.Unlock()
	}
}

func trafficStatShardIndex(key trafficStatKey) uint32 {
	hash := uint32(2166136261)
	hash = hashInt(hash, key.userID)
	hash = hashString(hash, key.sourceIP)
	hash = hashString(hash, key.mainDomain)
	hash = hashString(hash, key.destinationIP)
	hash = hashString(hash, key.destination)
	hash = hashInt(hash, int(key.destinationPort))
	hash = hashString(hash, key.network)
	hash = hashString(hash, key.category)
	return hash % trafficStatShardCount
}

func hashInt(hash uint32, value int) uint32 {
	return (hash ^ uint32(value)) * 16777619
}

func hashString(hash uint32, value string) uint32 {
	for i := 0; i < len(value); i++ {
		hash = (hash ^ uint32(value[i])) * 16777619
	}
	return hash
}

// checkDeviceGate rejects connections exceeding device limit.
// Strategy: merge local + global state when fresh; local-only when stale.
func (t *ConnTracker) checkDeviceGate(us *userStats, userID int, sourceIP string, limit int) bool {
	if us == nil || limit <= 0 || sourceIP == "" {
		return false
	}

	us.mu.RLock()
	_, knownLocal := us.ips[sourceIP]
	localCount := len(us.ips)
	us.mu.RUnlock()
	if knownLocal {
		return false
	}

	// Panel updates replace the complete snapshot. The selected map stays
	// immutable after globalMu is released.
	t.globalMu.RLock()
	var globalIPs map[string]bool
	if time.Since(t.globalLastUpdate) <= 60*time.Second {
		globalIPs = t.globalDevices[userID]
	}
	knownGlobal := globalIPs[sourceIP]
	t.globalMu.RUnlock()
	if knownGlobal || localCount+len(globalIPs) < limit {
		return false
	}

	// Recheck local membership after reacquiring the lock. Count the union
	// without allocating, since many local IPs may also appear on the panel.
	us.mu.RLock()
	if _, known := us.ips[sourceIP]; known {
		us.mu.RUnlock()
		return false
	}
	count := len(globalIPs)
	for ip := range us.ips {
		if !globalIPs[ip] {
			count++
		}
	}
	if count < limit {
		us.mu.RUnlock()
		return false
	}

	ipList := make([]string, 0, count+1)
	for ip := range us.ips {
		if !globalIPs[ip] {
			ipList = append(ipList, ip)
		}
	}
	us.mu.RUnlock()
	for ip := range globalIPs {
		ipList = append(ipList, ip)
	}
	ipList = append(ipList, sourceIP)
	sort.Strings(ipList)
	return sourceIP > ipList[limit-1]
}

func (t *ConnTracker) nextID() string {
	return "sb-" + formatInt36(t.idCounter.Add(1))
}

func formatInt36(n int64) string {
	const digits = "0123456789abcdefghijklmnopqrstuvwxyz"
	if n == 0 {
		return "0"
	}
	var buf [13]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = digits[n%36]
		n /= 36
	}
	return string(buf[i:])
}

// ─── Public API ─────────────────────────────────────────────────────────────

// GetUserTraffic returns per-user cumulative traffic, alive IPs, and active
// per-user TCP+UDP connection counts. This is O(users), not O(connections).
func (t *ConnTracker) GetUserTraffic() (traffic map[int][2]int64, aliveIPs map[int]map[string]bool, userConns map[int]int, connCount int) {
	t.usersMu.RLock()
	traffic = make(map[int][2]int64, len(t.users))
	aliveIPs = make(map[int]map[string]bool, len(t.users))
	userConns = make(map[int]int)
	for uid, us := range t.users {
		up := us.upload.Load()
		down := us.download.Load()
		if up > 0 || down > 0 {
			traffic[uid] = [2]int64{up, down}
		}

		us.mu.Lock()
		if len(us.ips) > 0 {
			ips := make(map[string]bool, len(us.ips))
			for ip := range us.ips {
				ips[ip] = true
			}
			aliveIPs[uid] = ips
		}
		if us.connCount > 0 {
			userConns[uid] = us.connCount
			connCount += us.connCount
		}
		us.mu.Unlock()
	}
	t.usersMu.RUnlock()
	return
}

func (t *ConnTracker) connShardFor(id string) *connShard {
	return &t.connShards[hashString(2166136261, id)%connShardCount]
}

// CloseByID force-closes a connection by its ID.
func (t *ConnTracker) CloseByID(id string) bool {
	shard := t.connShardFor(id)
	shard.mu.Lock()
	conn, ok := shard.conns[id]
	shard.mu.Unlock() // Close calls removeConnRef on this same shard.
	if !ok {
		return false
	}
	if conn != nil {
		conn.Close()
	}
	return true
}

// CloseByUUID force-closes ALL connections for a given user UUID.
func (t *ConnTracker) CloseByUUID(uuid string) int {
	// This is a no-op for now — sing-box doesn't expose per-user connection
	// kill easily. The kernel's RemoveUsers removes the inbound user which
	// prevents new connections, and existing connections will fail on next I/O.
	return 0
}

// ActiveCount returns the total number of active connections.
func (t *ConnTracker) ActiveCount() int {
	t.usersMu.RLock()
	total := 0
	for _, us := range t.users {
		us.mu.Lock()
		total += us.connCount
		us.mu.Unlock()
	}
	t.usersMu.RUnlock()
	return total
}

func (t *ConnTracker) removeConnRef(connID string) {
	shard := t.connShardFor(connID)
	shard.mu.Lock()
	delete(shard.conns, connID)
	shard.mu.Unlock()
}

// ─── trackedConn (TCP) ──────────────────────────────────────────────────────

// RateLimitedWriter wraps a Writer with non-blocking rate limiting.
// Uses AllowN for instant checks and context-aware waiting when needed.
type RateLimitedWriter struct {
	writer  io.Writer
	limiter *rate.Limiter
	ctx     context.Context
}

// Write implements io.Writer with rate limiting.
func (w *RateLimitedWriter) Write(b []byte) (int, error) {
	b = limitBuffer(b, w.limiter)
	if err := waitLimiterTokens(w.ctx, w.limiter, len(b)); err != nil {
		return 0, err
	}
	return w.writer.Write(b)
}

// RateLimitedReadCloser wraps a Reader with non-blocking rate limiting.
type RateLimitedReadCloser struct {
	reader  io.Reader
	limiter *rate.Limiter
	ctx     context.Context
}

// Read implements io.Reader with rate limiting.
func (r *RateLimitedReadCloser) Read(b []byte) (int, error) {
	n, err := r.reader.Read(limitBuffer(b, r.limiter))
	if limitErr := waitLimiterTokens(r.ctx, r.limiter, n); limitErr != nil {
		return n, limitErr
	}
	return n, err
}

func limitBuffer(b []byte, lim *rate.Limiter) []byte {
	if lim != nil {
		if burst := lim.Burst(); len(b) > burst {
			return b[:burst]
		}
	}
	return b
}

// A timer belongs exclusively to a single wait, even on a full-duplex connection.
var timerPool sync.Pool

// waitLimiterTokens handles whole datagrams and large zero-copy counts in
// burst-sized chunks. An oversized reservation alone would wait indefinitely.
func waitLimiterTokens(ctx context.Context, lim *rate.Limiter, n int) error {
	if lim == nil || n <= 0 {
		return nil
	}
	for n > 0 {
		now := time.Now()
		if lim.AllowN(now, n) {
			return nil
		}
		chunk := min(n, lim.Burst())
		if chunk <= 0 {
			return nil
		}
		resv := lim.ReserveN(now, chunk)
		if !resv.OK() {
			if err := ctx.Err(); err != nil {
				return err
			}
			// Retry once only if the burst shrank between Burst and ReserveN.
			newBurst := lim.Burst()
			if newBurst <= 0 || newBurst >= chunk {
				return nil
			}
			chunk = newBurst
			now = time.Now()
			resv = lim.ReserveN(now, chunk)
			if !resv.OK() {
				return ctx.Err()
			}
		}
		// An exhausted zero-rate bucket can accept a reservation with an
		// infinite delay. Compare at reservation time before the delay decays.
		if resv.DelayFrom(now) == rate.InfDuration {
			resv.Cancel()
			return ctx.Err()
		}
		n -= chunk
		delay := resv.Delay()
		if delay <= 0 {
			continue
		}
		timer, _ := timerPool.Get().(*time.Timer)
		if timer == nil {
			timer = time.NewTimer(delay)
		} else {
			timer.Reset(delay)
		}
		select {
		case <-timer.C:
			timerPool.Put(timer)
		case <-ctx.Done():
			resv.Cancel()
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timerPool.Put(timer)
			return ctx.Err()
		}
	}
	return nil
}

// CountFunc cannot return errors. Stop charging further chunks on cancellation.
func waitLimit(ctx context.Context, lim *rate.Limiter, n int64) {
	for lim != nil && n > 0 {
		chunk := min(n, int64(math.MaxInt))
		if waitLimiterTokens(ctx, lim, int(chunk)) != nil {
			return
		}
		n -= chunk
	}
}

type trackedConn struct {
	net.Conn
	tracker                *ConnTracker
	us                     *userStats // per-user stats (upload/download atomics + IP tracking)
	userID                 int        // user ID for device tracking
	connID                 string
	sourceIP               string
	statKey                trafficStatKey
	upLimiter, downLimiter *rate.Limiter
	ctx                    context.Context
	closed                 atomic.Bool
}

func (c *trackedConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(limitBuffer(b, c.upLimiter))
	if n > 0 && c.us != nil {
		c.tracker.addTrafficStat(c.statKey, int64(n), 0)
		c.us.upload.Add(int64(n))
	}
	if limitErr := waitLimiterTokens(c.ctx, c.upLimiter, n); limitErr != nil {
		return n, limitErr
	}
	return n, err
}

func (c *trackedConn) Write(b []byte) (int, error) {
	b = limitBuffer(b, c.downLimiter)
	if err := waitLimiterTokens(c.ctx, c.downLimiter, len(b)); err != nil {
		return 0, err
	}
	n, err := c.Conn.Write(b)
	if n > 0 && c.us != nil {
		c.tracker.addTrafficStat(c.statKey, 0, int64(n))
		c.us.download.Add(int64(n)) // 向入站写入 = 用户下载
	}
	return n, err
}

func (c *trackedConn) Close() error {
	if c.closed.CompareAndSwap(false, true) {
		if c.us != nil {
			c.us.removeConn(c.sourceIP)
		}
		c.tracker.removeConnRef(c.connID)
	}
	return c.Conn.Close()
}

// TCP and UDP zero-copy callbacks must charge the same direction as direct I/O.
func (t *ConnTracker) makeCountFunc(ctx context.Context, key *trafficStatKey, us *userStats, lim *rate.Limiter, upload bool) N.CountFunc {
	return func(n int64) {
		if upload {
			us.upload.Add(n)
			t.addTrafficStat(*key, n, 0)
		} else {
			us.download.Add(n)
			t.addTrafficStat(*key, 0, n)
		}
		waitLimit(ctx, lim, n)
	}
}

func (c *trackedConn) UnwrapReader() (io.Reader, []N.CountFunc) {
	if c.us == nil {
		return c.Conn, nil
	}
	return c.Conn, []N.CountFunc{c.tracker.makeCountFunc(c.ctx, &c.statKey, c.us, c.upLimiter, true)} // 从入站读取 = 用户上传
}

func (c *trackedConn) UnwrapWriter() (io.Writer, []N.CountFunc) {
	if c.us == nil {
		return c.Conn, nil
	}
	return c.Conn, []N.CountFunc{c.tracker.makeCountFunc(c.ctx, &c.statKey, c.us, c.downLimiter, false)} // 向入站写入 = 用户下载
}

func (c *trackedConn) Upstream() any           { return c.Conn }
func (c *trackedConn) ReaderReplaceable() bool { return true }
func (c *trackedConn) WriterReplaceable() bool { return true }

// ─── trackedPacketConn (UDP / QUIC) ─────────────────────────────────────────

type trackedPacketConn struct {
	N.PacketConn
	tracker                *ConnTracker
	us                     *userStats
	userID                 int
	sourceIP               string
	statKey                trafficStatKey
	upLimiter, downLimiter *rate.Limiter
	ctx                    context.Context
	closed                 atomic.Bool
}

func (c *trackedPacketConn) ReadPacket(buffer *buf.Buffer) (singM.Socksaddr, error) {
	dest, err := c.PacketConn.ReadPacket(buffer)
	if err == nil {
		n := int64(buffer.Len())
		if c.us != nil {
			c.tracker.addTrafficStat(c.statKey, n, 0)
			c.us.upload.Add(n) // 从入站读取 = 用户上传
		}
		if err := waitLimiterTokens(c.ctx, c.upLimiter, int(n)); err != nil {
			return dest, err
		}
	}
	return dest, err
}

func (c *trackedPacketConn) WritePacket(buffer *buf.Buffer, dest singM.Socksaddr) error {
	n := int64(buffer.Len())
	if err := waitLimiterTokens(c.ctx, c.downLimiter, int(n)); err != nil {
		return err
	}
	err := c.PacketConn.WritePacket(buffer, dest)
	if err == nil && c.us != nil {
		c.tracker.addTrafficStat(c.statKey, 0, n)
		c.us.download.Add(n) // 向入站写入 = 用户下载
	}
	return err
}

func (c *trackedPacketConn) Close() error {
	if c.closed.CompareAndSwap(false, true) && c.us != nil {
		c.us.removeConn(c.sourceIP)
	}
	return c.PacketConn.Close()
}

func (c *trackedPacketConn) UnwrapPacketReader() (N.PacketReader, []N.CountFunc) {
	if c.us == nil {
		return c.PacketConn, nil
	}
	return c.PacketConn, []N.CountFunc{c.tracker.makeCountFunc(c.ctx, &c.statKey, c.us, c.upLimiter, true)} // 从入站读取 = 用户上传
}

func (c *trackedPacketConn) UnwrapPacketWriter() (N.PacketWriter, []N.CountFunc) {
	if c.us == nil {
		return c.PacketConn, nil
	}
	return c.PacketConn, []N.CountFunc{c.tracker.makeCountFunc(c.ctx, &c.statKey, c.us, c.downLimiter, false)} // 向入站写入 = 用户下载
}

func (c *trackedPacketConn) Upstream() any           { return c.PacketConn }
func (c *trackedPacketConn) ReaderReplaceable() bool { return true }
func (c *trackedPacketConn) WriterReplaceable() bool { return true }
