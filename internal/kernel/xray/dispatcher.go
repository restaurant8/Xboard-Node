package xray

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"sync/atomic"
	_ "unsafe"

	xrayDispatcher "github.com/xtls/xray-core/app/dispatcher"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport"

	"github.com/cedar2025/xboard-node/internal/nlog"
)

// Access xray's internal config creator registry so we can replace the
// default dispatcher factory with ours. This runs AFTER xray's init()
// functions because our package imports xray (dependency order guarantee).
//
//go:linkname typeCreatorRegistry github.com/xtls/xray-core/common.typeCreatorRegistry
var typeCreatorRegistry map[reflect.Type]common.ConfigCreator

var origDispatcherFactory common.ConfigCreator

// globalLimitDispatcher is set when the factory creates a LimitDispatcher.
// The Xray kernel reads it to configure limits and get connections.
var globalLimitDispatcher atomic.Pointer[LimitDispatcher]

func init() {
	configType := reflect.TypeOf((*xrayDispatcher.Config)(nil))
	origDispatcherFactory = typeCreatorRegistry[configType]
	typeCreatorRegistry[configType] = limitDispatcherFactory
}

func limitDispatcherFactory(ctx context.Context, config interface{}) (interface{}, error) {
	orig, err := origDispatcherFactory(ctx, config)
	if err != nil {
		return nil, err
	}
	inner, ok := orig.(routing.Dispatcher)
	if !ok {
		return orig, nil
	}
	ld := &LimitDispatcher{
		inner:     orig,
		innerDisp: inner,
		activeIPs: make(map[string]map[string]int),
		userConns: make(map[string]int),
	}
	globalLimitDispatcher.Store(ld)
	nlog.Core().Debug("xray: limit dispatcher installed")
	return ld, nil
}

// LimitDispatcher wraps xray's DefaultDispatcher to enforce per-user
// admission checks before a request is dispatched into xray-core.
//
// It intentionally preserves transport.Link.Reader (xray's mux/XUDP close path
// requires the original concrete *pipe.Reader) and wraps only transport.Link.Writer
// with closeTrackingWriter for safe connection lifecycle bookkeeping.
type LimitDispatcher struct {
	inner     interface{}        // original DefaultDispatcher (Feature + Dispatcher)
	innerDisp routing.Dispatcher // same object, typed as Dispatcher

	// mu protects immutable-replaced user limit/identity snapshots.
	mu           sync.RWMutex
	deviceLimits map[string]int // email → max devices
	emailToUID   map[string]int // email → panel user ID

	// connStatsMu protects epoch, per-user active TCP+UDP counts, unified active
	// source IP refcounts (TCP + UDP), and updates to connCount. Keeping all
	// active IPs in one map avoids limited/unlimited table drift when
	// device_limit changes at runtime and ensures UDP sessions count toward
	// device limits consistently. Never nested with mu to avoid deadlock.
	connStatsMu sync.Mutex
	epoch       uint64
	activeIPs   map[string]map[string]int // email → sourceIP → active TCP+UDP refcount
	userConns   map[string]int            // email → active TCP+UDP connections

	connCount atomic.Int64 // total active connections tracked by dispatcher
}

// ─── routing.Dispatcher ──────────────────────────────────────────────────────

func (d *LimitDispatcher) Dispatch(ctx context.Context, dest net.Destination) (*transport.Link, error) {
	email, sourceIP, admitEpoch, err := d.identifyAndCheck(ctx)
	if err != nil {
		return nil, err
	}

	tracked := false
	if email != "" && sourceIP != "" {
		defer func() {
			if !tracked {
				d.delConnIfEpoch(email, sourceIP, admitEpoch)
			}
		}()
	}

	link, err := d.innerDisp.Dispatch(ctx, dest)
	if err != nil {
		return nil, err
	}
	if link == nil {
		return nil, nil
	}

	if email != "" {
		d.trackLinkWithEpoch(link, email, sourceIP, admitEpoch)
		tracked = true
	}
	return link, nil
}

func (d *LimitDispatcher) DispatchLink(ctx context.Context, dest net.Destination, link *transport.Link) error {
	email, sourceIP, admitEpoch, err := d.identifyAndCheck(ctx)
	if err != nil {
		return err
	}

	if email != "" {
		if link == nil {
			defer d.delConnIfEpoch(email, sourceIP, admitEpoch)
			return d.innerDisp.DispatchLink(ctx, dest, link)
		}
		release := d.trackLinkWithEpoch(link, email, sourceIP, admitEpoch)
		// DefaultDispatcher.DispatchLink blocks synchronously until the outbound
		// finishes processing. Deferring the idempotent release ensures slots and
		// counters never leak on normal return, error return, or panic.
		defer release()
	}
	return d.innerDisp.DispatchLink(ctx, dest, link)
}

// normalizeSourceIP safely extracts and canonicalizes a session's source IP.
// Returns "" for nil/domain/empty addresses and unmaps IPv4-mapped IPv6
// addresses (::ffff:a.b.c.d → a.b.c.d) to prevent panics and double counting.
func normalizeSourceIP(si *session.Inbound) string {
	if si == nil || si.Source.Address == nil || !si.Source.Address.Family().IsIP() {
		return ""
	}
	ip := si.Source.Address.IP()
	if len(ip) == 0 {
		return ""
	}
	if ip4 := ip.To4(); ip4 != nil {
		return ip4.String()
	}
	return ip.String()
}

// identifyAndCheck extracts user identity from the session context, enforces
// device limits, and returns the user's email, normalized source IP, and the
// connection stats epoch under which the admission slot was recorded.
// Returns a non-nil error only when the connection should be rejected.
func (d *LimitDispatcher) identifyAndCheck(ctx context.Context) (email, sourceIP string, epoch uint64, err error) {
	si := session.InboundFromContext(ctx)
	if si == nil || si.User == nil || len(si.User.Email) == 0 {
		return "", "", 0, nil
	}
	email = si.User.Email
	sourceIP = normalizeSourceIP(si)

	rejected, admitEpoch := d.checkDeviceLimitWithEpoch(email, sourceIP)
	if rejected {
		nlog.Core().Debug("xray: device limit exceeded")
		return "", "", 0, errors.New("device limit exceeded for " + email)
	}
	return email, sourceIP, admitEpoch, nil
}

// trackLink preserves link.Reader (required by xray's mux/XUDP close path) and
// wraps only link.Writer so the dispatcher atomically releases device-limit and
// per-user concurrency state when the link closes.
func (d *LimitDispatcher) trackLink(link *transport.Link, email, sourceIP string) func() {
	return d.trackLinkInternal(link, email, sourceIP, 0, false)
}

func (d *LimitDispatcher) trackLinkWithEpoch(link *transport.Link, email, sourceIP string, admitEpoch uint64) func() {
	return d.trackLinkInternal(link, email, sourceIP, admitEpoch, true)
}

func (d *LimitDispatcher) trackLinkInternal(link *transport.Link, email, sourceIP string, admitEpoch uint64, matchEpoch bool) func() {
	if link == nil {
		if sourceIP != "" {
			var once sync.Once
			return func() {
				once.Do(func() {
					if matchEpoch {
						d.delConnIfEpoch(email, sourceIP, admitEpoch)
					} else {
						d.delConn(email, sourceIP)
					}
				})
			}
		}
		return func() {}
	}

	d.connStatsMu.Lock()
	if matchEpoch && d.epoch != admitEpoch {
		d.connStatsMu.Unlock()
		return func() {}
	}
	epoch := d.epoch
	if d.userConns == nil {
		d.userConns = make(map[string]int)
	}
	d.userConns[email]++
	d.connCount.Add(1)
	d.connStatsMu.Unlock()

	onClose := func() {
		d.connStatsMu.Lock()
		if d.epoch == epoch {
			if sourceIP != "" {
				d.delConnLocked(email, sourceIP)
			}
			d.decUserConnLocked(email)
			if cur := d.connCount.Add(-1); cur < 0 {
				d.connCount.Store(0)
			}
		}
		d.connStatsMu.Unlock()
	}

	w := &closeTrackingWriter{
		Writer:  link.Writer,
		onClose: onClose,
	}
	link.Writer = w
	return w.release
}

// ─── features.Feature (delegated) ───────────────────────────────────────────

func (d *LimitDispatcher) Type() interface{} { return routing.DispatcherType() }

func (d *LimitDispatcher) Start() error {
	if s, ok := d.inner.(interface{ Start() error }); ok {
		return s.Start()
	}
	return nil
}

func (d *LimitDispatcher) Close() error {
	if c, ok := d.inner.(interface{ Close() error }); ok {
		return c.Close()
	}
	return nil
}

// ─── Limit management (called by Xray kernel) ──────────────────────────────

func (d *LimitDispatcher) UpdateLimits(emailToUID map[string]int, deviceLimits, _ map[string]int) {
	d.mu.Lock()
	d.emailToUID = emailToUID
	d.deviceLimits = deviceLimits
	d.mu.Unlock()

}

func (d *LimitDispatcher) ResetConns() {
	// Clear active TCP/UDP IPs, per-user connection counters, and total count
	// atomically under connStatsMu while advancing epoch so late onClose
	// callbacks from prior connections cannot corrupt state or underflow connCount.
	d.connStatsMu.Lock()
	d.epoch++
	d.activeIPs = make(map[string]map[string]int)
	d.userConns = make(map[string]int)
	d.connCount.Store(0)
	d.connStatsMu.Unlock()
}

// GetConnectionState returns dispatcher-tracked alive IPs, per-user active
// TCP+UDP connection counts, and total connection count.
// Traffic bytes are intentionally left to xray's built-in stats pipeline.
func (d *LimitDispatcher) GetConnectionState() (aliveIPs map[int]map[string]bool, userConns map[int]int, connCount int) {
	aliveIPs = make(map[int]map[string]bool)
	userConns = make(map[int]int)

	// emailToUID is only ever replaced wholesale (UpdateLimits), never mutated
	// in place, so the captured reference stays safe to read after unlocking.
	d.mu.RLock()
	emailToUID := d.emailToUID
	d.mu.RUnlock()

	// Collect unified TCP+UDP active IPs, per-user connection counts, and total
	// connection count together under connStatsMu so concurrent closes never
	// produce mismatched snapshots.
	d.connStatsMu.Lock()
	for email, ips := range d.activeIPs {
		uid := emailToUID[email]
		if uid == 0 || len(ips) == 0 {
			continue
		}
		existing := aliveIPs[uid]
		if existing == nil {
			existing = make(map[string]bool, len(ips))
			aliveIPs[uid] = existing
		}
		for ip, ref := range ips {
			if ref > 0 {
				existing[ip] = true
			}
		}
	}
	for email, cnt := range d.userConns {
		uid := emailToUID[email]
		if uid == 0 || cnt <= 0 {
			continue
		}
		userConns[uid] += cnt
	}
	connCount = int(d.connCount.Load())
	d.connStatsMu.Unlock()

	return
}

func (d *LimitDispatcher) incUserConn(email string) {
	d.connStatsMu.Lock()
	if d.userConns == nil {
		d.userConns = make(map[string]int)
	}
	d.userConns[email]++
	d.connStatsMu.Unlock()
}

func (d *LimitDispatcher) decUserConnLocked(email string) {
	if d.userConns != nil {
		if n := d.userConns[email] - 1; n > 0 {
			d.userConns[email] = n
		} else {
			delete(d.userConns, email)
		}
	}
}

func (d *LimitDispatcher) addActiveIPLocked(email, sourceIP string) {
	if d.activeIPs == nil {
		d.activeIPs = make(map[string]map[string]int)
	}
	m := d.activeIPs[email]
	if m == nil {
		m = make(map[string]int)
		d.activeIPs[email] = m
	}
	m[sourceIP]++
}

func (d *LimitDispatcher) addUnlimitedIP(email, sourceIP string) {
	if sourceIP == "" {
		return
	}
	d.connStatsMu.Lock()
	d.addActiveIPLocked(email, sourceIP)
	d.connStatsMu.Unlock()
}

// ─── Internal helpers ───────────────────────────────────────────────────────

// checkDeviceLimit enforces per-user device limits across both TCP and UDP
// sessions and records active source IP refcounts in a single map so runtime
// device_limit updates immediately account for existing connections.
func (d *LimitDispatcher) checkDeviceLimit(email, sourceIP string) bool {
	rejected, _ := d.checkDeviceLimitWithEpoch(email, sourceIP)
	return rejected
}

func (d *LimitDispatcher) checkDeviceLimitWithEpoch(email, sourceIP string) (bool, uint64) {
	if sourceIP == "" {
		d.connStatsMu.Lock()
		epoch := d.epoch
		d.connStatsMu.Unlock()
		return false, epoch
	}

	d.mu.RLock()
	limit, hasLimit := d.deviceLimits[email]
	d.mu.RUnlock()

	d.connStatsMu.Lock()
	defer d.connStatsMu.Unlock()

	if !hasLimit || limit <= 0 {
		d.addActiveIPLocked(email, sourceIP)
		return false, d.epoch
	}

	ips := d.activeIPs[email]
	if ips != nil && (ips[sourceIP] > 0 || len(ips) < limit) {
		ips[sourceIP]++
		return false, d.epoch
	}
	if ips == nil {
		d.addActiveIPLocked(email, sourceIP)
		return false, d.epoch
	}

	// Existing sessions retain their slots until they close. Admitting a new
	// lexicographically smaller IP would exceed the limit without evicting an
	// existing session, so reject every new source while all slots are occupied.
	return true, d.epoch
}

// delConn decrements the active source IP refcount when a connection closes.
func (d *LimitDispatcher) delConn(email, sourceIP string) {
	if sourceIP == "" {
		return
	}
	d.connStatsMu.Lock()
	d.delConnLocked(email, sourceIP)
	d.connStatsMu.Unlock()
}

func (d *LimitDispatcher) delConnIfEpoch(email, sourceIP string, epoch uint64) {
	if sourceIP == "" {
		return
	}
	d.connStatsMu.Lock()
	if d.epoch == epoch {
		d.delConnLocked(email, sourceIP)
	}
	d.connStatsMu.Unlock()
}

func (d *LimitDispatcher) delConnLocked(email, sourceIP string) {
	if ips, ok := d.activeIPs[email]; ok {
		ips[sourceIP]--
		if ips[sourceIP] <= 0 {
			delete(ips, sourceIP)
		}
		if len(ips) == 0 {
			delete(d.activeIPs, email)
		}
	}
}

type closeTrackingWriter struct {
	buf.Writer
	onClose func()
	once    sync.Once
}

func (w *closeTrackingWriter) release() {
	w.once.Do(w.onClose)
}

func (w *closeTrackingWriter) Close() error {
	w.release()
	return common.Close(w.Writer)
}

func (w *closeTrackingWriter) Interrupt() {
	w.release()
	common.Interrupt(w.Writer)
}
