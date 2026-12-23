package service

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/time/rate"

	"github.com/cedar2025/xboard-node/internal/buildinfo"
	"github.com/cedar2025/xboard-node/internal/cert"
	"github.com/cedar2025/xboard-node/internal/cert/dnsproviders"
	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/controlplane"
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/kernel/singbox"
	"github.com/cedar2025/xboard-node/internal/kernel/xray"
	"github.com/cedar2025/xboard-node/internal/limiter"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/cedar2025/xboard-node/internal/monitor"
	"github.com/cedar2025/xboard-node/internal/nlog"
	"github.com/cedar2025/xboard-node/internal/publicip"
	"github.com/cedar2025/xboard-node/internal/report"
	"github.com/cedar2025/xboard-node/internal/tracker"
)

type Service struct {
	cfg          *config.Config
	source       controlplane.Source
	sink         controlplane.Sink
	kernel       kernel.Kernel
	tracker      *tracker.Tracker
	limiter      *limiter.Limiter
	speedTracker *limiter.SpeedTracker
	cert         *cert.Manager

	lastConfig *model.NodeSpec
	lastUsers  []model.UserSpec

	// nodeLog is the logger with node context for this service instance.
	nodeLog *nlog.NodeLog

	// appliedState tracks the configuration and users that are currently
	// successfully running in the kernel.
	appliedState struct {
		Config *model.NodeSpec
		Users  []model.UserSpec
	}

	pushInterval     int // seconds
	pullInterval     int // seconds
	trafficStatsMode string
	diagnosticUntil  time.Time
	appliedTLS       kernel.TLSCert
	certRetryAt      time.Time
	certRetryDelay   time.Duration
	revision         uint64
	ready            atomic.Bool

	lastUserHash   string     // hash of user list for change detection
	lastConfigHash string     // hash of full config for change detection
	pullBackoff    apiBackoff // backoff for panel pull failures
	pushBackoff    apiBackoff // backoff for panel push failures

	// emptyUserSyncStreak counts consecutive full-sync responses that carried
	// zero users while a non-empty set was applied. Used to ride out transient
	// panel/DB/cache hiccups instead of wiping every inbound user on a single
	// bad response. Only mutated from the main service goroutine.
	emptyUserSyncStreak int

	// pushActive prevents overlapping push/pull goroutines.
	pushActive    atomic.Bool
	pullActive    atomic.Bool
	reportMu      sync.Mutex
	reportSeq     uint64
	retryTraffic  map[int][2]int64
	retryStats    []report.TrafficStat
	retryReportID string
	retryRecordAt int64
	pushCancel    context.CancelFunc
	pushDone      chan struct{}
	backlog       []billingPacket
	// pullResults delivers async pullViaAPI results back to the main goroutine.
	pullResults chan pullResult

	wsClient         controlplane.PushClient        // Push client (nil if push is not enabled)
	wsEvents         chan controlplane.Event        // receives data events from push transport
	wsStatusCh       chan controlplane.StatusChange // receives push connectivity notifications
	wsCancel         context.CancelFunc             // cancels the WS client goroutine
	wsDisconnectAt   time.Time                      // when WS last disconnected (zero if connected)
	wsResyncPending  atomic.Bool
	machineMailbox   *controlplane.NodeMailbox
	machineMailboxCh <-chan struct{}

	// metricsMu: lastUsers, lastConfig, wsClient, wsDisconnectAt (buildMetrics vs main loop).
	metricsMu sync.RWMutex
}

// pullResult carries the outcome of an async pullViaAPI back to the main goroutine.
type pullResult struct {
	config               *model.NodeSpec
	users                []model.UserSpec
	configHash           string
	userHash             string
	revision             uint64
	trafficStatsMode     string
	trafficStatsInterval int
}

// apiBackoff implements simple exponential backoff for API failures.
type apiBackoff struct {
	mu            sync.Mutex
	skipRemaining int
}

func (b *apiBackoff) shouldSkip() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.skipRemaining > 0 {
		b.skipRemaining--
		return true
	}
	return false
}

func (b *apiBackoff) onSuccess() {
	b.mu.Lock()
	b.skipRemaining = 0
	b.mu.Unlock()
}

func (b *apiBackoff) onFailure() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.skipRemaining <= 0 {
		b.skipRemaining = 1
	} else if b.skipRemaining < 8 {
		b.skipRemaining *= 2
	}
}

func New(cfg *config.Config) *Service {
	var cp controlplane.ControlPlane
	if cfg.IsStandalone() {
		cp = controlplane.NewLocalControlPlane(cfg)
	} else {
		cp = controlplane.NewPanelControlPlane(cfg.Panel, cfg.WS, cfg.Kernel)
	}
	return newService(cfg, cp)
}

// NewWithControlPlane creates a Service with an externally-provided
// ControlPlane. Used by the machine orchestrator to inject a
// MachinePanelControlPlane with WS mux routing.
func NewWithControlPlane(cfg *config.Config, cp controlplane.ControlPlane) *Service {
	return newService(cfg, cp)
}

func newService(cfg *config.Config, cp controlplane.ControlPlane) *Service {
	certMgr := cert.NewManager(cfg.Cert)

	var k kernel.Kernel
	switch cfg.Kernel.Type {
	case "singbox":
		k = singbox.New(cfg.Kernel)
	case "xray":
		k = xray.New(cfg.Kernel)
	default:
		nlog.Core().Warn("unsupported kernel type, defaulting to sing-box", "type", cfg.Kernel.Type)
		k = singbox.New(cfg.Kernel)
	}

	l := limiter.New()
	st := limiter.NewSpeedTracker(l)

	trk := tracker.New()
	if lifecycle, ok := k.(interface {
		SetTrafficHandoff(func(map[int][2]int64), func())
	}); ok {
		lifecycle.SetTrafficHandoff(trk.RestoreTraffic, trk.ResetTrafficBaseline)
	}
	trk.SetIntervalSeconds(cfg.Node.TrackInterval)

	return &Service{
		cfg:          cfg,
		source:       cp,
		sink:         cp,
		kernel:       k,
		tracker:      trk,
		limiter:      l,
		speedTracker: st,
		cert:         certMgr,
		wsEvents:     make(chan controlplane.Event, 16),
		wsStatusCh:   make(chan controlplane.StatusChange, 4),
		pullResults:  make(chan pullResult, 1),
	}
}

func (s *Service) nextReportIDLocked() string {
	s.reportSeq++
	nodeID := 0
	if s.cfg != nil {
		nodeID = s.cfg.Panel.NodeID
	}
	return fmt.Sprintf("node-%d-%d-%d", nodeID, time.Now().UnixNano(), s.reportSeq)
}

func (s *Service) takeTrafficReport() (map[int][2]int64, string, bool) {
	s.reportMu.Lock()
	if s.retryReportID != "" {
		traffic := cloneTraffic(s.retryTraffic)
		reportID := s.retryReportID
		s.reportMu.Unlock()
		return traffic, reportID, true
	}
	s.reportMu.Unlock()

	traffic := s.tracker.FlushTraffic()
	if len(traffic) == 0 {
		return traffic, "", false
	}

	s.reportMu.Lock()
	reportID := s.nextReportIDLocked()
	s.reportMu.Unlock()

	return traffic, reportID, false
}

func (s *Service) rememberFailedTraffic(reportID string, traffic map[int][2]int64, stats []report.TrafficStat, retrying bool) {
	if len(traffic) == 0 && len(stats) == 0 {
		return
	}

	if reportID == "" {
		s.tracker.RestoreTraffic(traffic)
		return
	}

	s.reportMu.Lock()
	defer s.reportMu.Unlock()
	if retrying {
		return
	}

	s.reserveReportLocked(reportID, time.Now().Unix(), traffic, stats)
}

func (s *Service) reserveReportLocked(reportID string, at int64, traffic map[int][2]int64, stats []report.TrafficStat) {
	s.retryRecordAt = at
	s.retryTraffic = cloneTraffic(traffic)
	s.retryStats = cloneTrafficStats(stats)
	s.retryReportID = reportID
}

func (s *Service) clearRetryTraffic(reportID string, retrying bool) {
	if !retrying || reportID == "" {
		return
	}

	s.reportMu.Lock()
	defer s.reportMu.Unlock()
	s.clearRetryLocked(reportID)
}

func (s *Service) clearRetryLocked(reportID string) {
	if s.retryReportID == reportID {
		s.retryTraffic = nil
		s.retryStats = nil
		s.retryReportID = ""
		s.retryRecordAt = 0
	}
}

func cloneTraffic(src map[int][2]int64) map[int][2]int64 {
	if len(src) == 0 {
		return nil
	}

	dst := make(map[int][2]int64, len(src))
	for uid, traffic := range src {
		dst[uid] = traffic
	}
	return dst
}

func cloneTrafficStats(src []report.TrafficStat) []report.TrafficStat {
	if len(src) == 0 {
		return nil
	}

	dst := make([]report.TrafficStat, len(src))
	copy(dst, src)
	return dst
}

const (
	trafficStatsModeOff        = "off"
	trafficStatsModePrivacy    = "privacy"
	trafficStatsModeDiagnostic = "diagnostic"
	trafficStatsCategoryTotal  = "total"
)

func normalizeTrafficStatsMode(mode string) string {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case trafficStatsModePrivacy:
		return trafficStatsModePrivacy
	case trafficStatsModeDiagnostic:
		return trafficStatsModeDiagnostic
	default:
		return trafficStatsModeOff
	}
}

func (s *Service) takeTrafficStats(retrying bool, traffic map[int][2]int64, recordAt time.Time) []report.TrafficStat {
	if retrying {
		s.reportMu.Lock()
		stats := cloneTrafficStats(s.retryStats)
		s.reportMu.Unlock()
		return stats
	}

	var detailed []report.TrafficStat
	if normalizeTrafficStatsMode(s.trafficStatsMode) == trafficStatsModeDiagnostic {
		detailed = s.kernel.FlushTrafficStats()
	}
	return s.buildTrafficStats(traffic, detailed, recordAt)
}

func (s *Service) buildTrafficStats(traffic map[int][2]int64, detailed []report.TrafficStat, recordAt time.Time) []report.TrafficStat {
	mode := normalizeTrafficStatsMode(s.trafficStatsMode)
	if mode == trafficStatsModeOff {
		return nil
	}

	if mode == trafficStatsModeDiagnostic && len(detailed) > 0 {
		stats := make([]report.TrafficStat, 0, len(detailed))
		for _, stat := range detailed {
			if stat.U <= 0 && stat.D <= 0 {
				continue
			}
			if stat.Category == "" {
				stat.Category = "unknown"
			}
			if stat.RecordAt == 0 {
				stat.RecordAt = recordAt.Unix()
			}
			stats = append(stats, stat)
		}
		if len(stats) > 0 {
			return stats
		}
	}

	if len(traffic) == 0 {
		return nil
	}

	var upload, download int64
	for _, item := range traffic {
		if item[0] > 0 {
			upload += item[0]
		}
		if item[1] > 0 {
			download += item[1]
		}
	}
	if upload <= 0 && download <= 0 {
		return nil
	}

	stat := report.TrafficStat{
		Category: trafficStatsCategoryTotal,
		U:        upload,
		D:        download,
		RecordAt: recordAt.Unix(),
	}
	if mode == trafficStatsModeDiagnostic {
		mainDomain := ""
		stat.MainDomain = &mainDomain
	}
	return []report.TrafficStat{stat}
}

func (s *Service) applyTrafficStatsSettings(mode string) {
	if strings.TrimSpace(mode) == "" {
		return
	}
	next := normalizeTrafficStatsMode(mode)
	if next == trafficStatsModeDiagnostic {
		s.diagnosticUntil = time.Now().Add(10 * time.Minute)
	}
	if next == s.trafficStatsMode {
		return
	}
	if next != trafficStatsModeDiagnostic {
		if s.pushCancel != nil {
			s.pushCancel()
		}
		s.reportMu.Lock()
		s.retryStats = nil
		if len(s.retryTraffic) == 0 {
			s.retryReportID = ""
			s.retryRecordAt = 0
		}
		s.reportMu.Unlock()
	}
	s.trafficStatsMode = next
	s.kernel.SetTrafficStatsEnabled(next == trafficStatsModeDiagnostic)
	nlog.Core().Info("traffic stats mode updated", "mode", next)
}

func (s *Service) Ready() bool { return s.ready.Load() }

func (s *Service) expireDiagnosticConsent(now time.Time) {
	if s.trafficStatsMode == trafficStatsModeDiagnostic && !now.Before(s.diagnosticUntil) {
		s.applyTrafficStatsSettings(trafficStatsModeOff)
	}
}

func (s *Service) maintainLocalState(ctx context.Context, now time.Time) {
	s.expireDiagnosticConsent(now)
	if s.lastConfig == nil || len(s.lastUsers) == 0 {
		return
	}
	tls := s.cert.TLSCert()
	matches := func() bool {
		return bytes.Equal(s.appliedTLS.CertPEM, tls.CertPEM) && bytes.Equal(s.appliedTLS.KeyPEM, tls.KeyPEM)
	}
	if !matches() {
		if now.Before(s.certRetryAt) {
			return
		}
		s.applyChanges(ctx, true, false)
		if !matches() {
			s.certRetryDelay = min(15*time.Minute, max(time.Minute, 2*s.certRetryDelay))
			s.certRetryAt = now.Add(s.certRetryDelay)
			return
		}
	}
	s.certRetryAt, s.certRetryDelay = time.Time{}, 0
}

func (s *Service) Run(ctx context.Context) error {
	// Start cert manager (handles auto-TLS or manual cert verification)
	if err := s.cert.Start(ctx); err != nil {
		return fmt.Errorf("cert manager: %w", err)
	}
	defer s.cert.Stop()

	// Handshake: get WS config + initial data in one call
	if err := s.initialSetup(ctx); err != nil {
		return fmt.Errorf("initial setup: %w", err)
	}
	defer s.ready.Store(false)
	if s.sink.SupportsReporting() {
		s.restoreReports()
	}

	// Set up tickers
	trackTicker := time.NewTicker(time.Duration(s.cfg.Node.TrackInterval) * time.Second)
	pushInterval := time.Duration(math.Max(float64(s.pushInterval), 5)) * time.Second
	pullInterval := time.Duration(s.pullInterval) * time.Second
	reportTicker := time.NewTicker(pushInterval)
	pullTicker := time.NewTicker(pullInterval)
	deviceReportTicker := time.NewTicker(time.Duration(s.cfg.Node.DeviceReportInterval) * time.Second)

	// WS discovery: when in REST-only mode, periodically re-handshake to check
	// if WS has been enabled. When WS is disconnected for too long, re-check
	// if it's still available.
	wsDiscoveryTicker := time.NewTicker(time.Duration(s.cfg.WS.DiscoveryInterval) * time.Second)

	maintenance := time.NewTicker(30 * time.Second)
	defer maintenance.Stop()
	reconcile := time.NewTicker(5 * time.Minute)
	defer reconcile.Stop()
	defer trackTicker.Stop()
	defer reportTicker.Stop()
	defer pullTicker.Stop()
	defer deviceReportTicker.Stop()
	defer wsDiscoveryTicker.Stop()

	s.startWSClient(ctx)

	for {
		s.ready.Store(s.lastConfig != nil && s.lastUserHash != "" && (len(s.lastUsers) == 0 || s.kernel.IsRunning()))
		select {
		case <-ctx.Done():
			s.ready.Store(false)
			if s.pushCancel != nil {
				s.pushCancel()
			}
			s.stopKernel()
			s.pushReportSync()
			return nil

		case <-trackTicker.C:
			s.trackAndEnforce(ctx)

		case <-reportTicker.C:
			s.pushReportAsync()

		case <-deviceReportTicker.C:
			s.reportDevices()

		case now := <-maintenance.C:
			s.maintainLocalState(ctx, now)
		case <-reconcile.C:
			// Refresh a long-lived WS session and diagnostic consent even if
			// no config events arrive or a panel returns a cached response.
			if (s.wsClient != nil && s.wsClient.IsConnected()) || s.trafficStatsMode == trafficStatsModeDiagnostic {
				s.wsResyncPending.Store(true)
				s.pullViaAPIAsync(ctx)
			}
		case <-pullTicker.C:
			if s.wsClient != nil && s.wsClient.IsConnected() && !s.wsResyncPending.Load() && s.emptyUserSyncStreak == 0 {
				continue
			}
			s.pullViaAPIAsync(ctx)

		case result := <-s.pullResults:
			s.applyPullResult(ctx, result)

		case <-wsDiscoveryTicker.C:
			s.wsDiscovery(ctx)

		case status := <-s.wsStatusCh:
			s.handleWSStatus(ctx, status)

		case <-s.machineMailboxCh:
			s.drainMachineMailbox(ctx)

		case event := <-s.wsEvents:
			s.handleWSEvent(ctx, event)
		}
	}
}

func (s *Service) initialSetup(ctx context.Context) error {
	// Register speed limit lookup with kernel unconditionally (before push/poll branch).
	s.kernel.SetSpeedLimitFunc(s.speedTracker.GetLimiter)
	if dl, ok := s.kernel.(interface {
		SetDirectionalSpeedLimitFunc(func(string) (*rate.Limiter, *rate.Limiter))
	}); ok {
		dl.SetDirectionalSpeedLimitFunc(s.speedTracker.GetLimiters)
	}
	s.kernel.SetDeviceLimitFunc(s.limiter.GetDeviceLimitByUUID)

	bootstrap, err := s.source.Initial(ctx, s.wsMetrics, s.wsEvents, s.wsStatusCh)
	if err != nil {
		return err
	}

	if err := s.tracker.SetSnapshotEpoch(bootstrap.SnapshotEpoch); err != nil {
		return err
	}

	if s.cfg.Node.PushInterval == 0 && bootstrap.PushInterval > 0 {
		s.pushInterval = bootstrap.PushInterval
	} else {
		s.pushInterval = s.cfg.Node.PushInterval
	}
	if s.pushInterval == 0 {
		s.pushInterval = 60
	}

	s.applyTrafficStatsSettings(normalizeTrafficStatsMode(bootstrap.TrafficStatsMode))

	if s.cfg.Node.PullInterval == 0 && bootstrap.PullInterval > 0 {
		s.pullInterval = bootstrap.PullInterval
	} else {
		s.pullInterval = s.cfg.Node.PullInterval
	}
	if s.pullInterval == 0 {
		s.pullInterval = 60
	}

	if bootstrap.Push != nil {
		s.wsClient = bootstrap.Push
	}
	s.machineMailbox = bootstrap.Mailbox
	if s.machineMailbox != nil {
		s.machineMailboxCh = s.machineMailbox.NotifyCh()
	}
	if bootstrap.Config == nil {
		if bootstrap.Push != nil {
			// In machine mode a shared WS client may be available before the first
			// per-node snapshot arrives. In that case we wait for subsequent WS/REST
			// updates instead of failing startup.
			return nil
		}
		return fmt.Errorf("initial config is nil")
	}
	if err := validateNodeRuntime(s.cfg, s.kernel.Protocols(), bootstrap.Config, s.cert.TLSCert()); err != nil {
		return err
	}

	s.metricsMu.Lock()
	s.lastConfig = bootstrap.Config
	s.metricsMu.Unlock()
	s.lastConfigHash = computeConfigHash(bootstrap.Config)
	s.updateUserState(bootstrap.Users)

	nlog.Core().Info("initial snapshot ready",
		"protocol", bootstrap.Config.Protocol,
		"port", bootstrap.Config.ServerPort,
		"users", len(bootstrap.Users),
	)

	if len(bootstrap.Users) == 0 {
		nlog.Core().Warn("no users, kernel will not start until users are available")
		s.markMailboxReadyAndDrain(ctx)
		return nil
	}

	s.applyRemoteOverrides(ctx, bootstrap.Config)
	if !s.startKernel(bootstrap.Config, bootstrap.Users) {
		return fmt.Errorf("start kernel")
	}
	s.markMailboxReadyAndDrain(ctx)
	return nil
}

// applyRemoteOverrides updates service-level settings (log level, cert config)
// from the panel's NodeConfig. Returns true if cert paths changed (kernel restart needed).
func (s *Service) applyRemoteOverrides(ctx context.Context, nc *model.NodeSpec) bool {
	if nc == nil {
		return false
	}

	// Dynamic Log Level (Kernel)
	if nc.KernelLogLevel != "" && nc.KernelLogLevel != s.cfg.Kernel.LogLevel {
		nlog.Core().Info("cert: kernel log level override", "old", s.cfg.Kernel.LogLevel, "new", nc.KernelLogLevel)
		s.cfg.Kernel.LogLevel = nc.KernelLogLevel
	}

	// Certificate configuration from panel (panel-first: takes precedence over local config)
	if nc.CertConfig != nil {
		return s.applyNodeCert(ctx, nc.CertConfig)
	}

	// Legacy fields (deprecated: prefer cert_config)
	if nc.AutoTLS != s.cfg.Cert.AutoTLS {
		nlog.Core().Info("cert: auto_tls policy changed (deprecated field)", "new", nc.AutoTLS)
		s.cfg.Cert.AutoTLS = nc.AutoTLS
	}
	if nc.Domain != "" && nc.Domain != s.cfg.Cert.Domain {
		s.cfg.Cert.Domain = nc.Domain
	}

	return false
}

// applyPanelCert converts a panel CertConfig into the local config format and
// reconfigures the cert manager. Reports whether cert paths changed.
func (s *Service) applyNodeCert(ctx context.Context, newCfg *config.CertConfig) bool {
	if newCfg == nil {
		return false
	}
	cfgCopy := *newCfg
	cfgCopy.CertDir = s.cfg.Cert.CertDir

	changed, err := s.cert.Reconfigure(ctx, cfgCopy)
	if err != nil {
		nlog.Core().Error("failed to apply runtime cert config", "mode", cfgCopy.CertMode, "error", err)
		return false
	}
	s.cfg.Cert = cfgCopy
	if changed {
		msg := fmt.Sprintf("cert: material updated, has_cert=%v", s.cert.HasCert())
		if s.nodeLog != nil {
			s.nodeLog.Info(msg)
		} else {
			nlog.Core().Info(msg)
		}
	}
	return changed
}

// startWSClient starts the push client goroutine if a client is configured.
func (s *Service) startWSClient(ctx context.Context) {
	if s.wsClient == nil {
		return
	}
	wsCtx, wsCancel := context.WithCancel(ctx)
	s.wsCancel = wsCancel
	go s.wsClient.Run(wsCtx)
}

func (s *Service) markMailboxReadyAndDrain(ctx context.Context) {
	if s.machineMailbox == nil {
		return
	}
	// Seed mailbox with bootstrap state so delta events can be applied
	// incrementally instead of always triggering REST reconciliation.
	s.metricsMu.RLock()
	users := s.lastUsers
	config := s.lastConfig
	s.metricsMu.RUnlock()
	s.machineMailbox.SeedBaseline(users, config)
	s.machineMailbox.MarkReady()
	s.drainMachineMailbox(ctx)
}

func (s *Service) drainMachineMailbox(ctx context.Context) {
	if s.machineMailbox == nil {
		return
	}
	state := s.machineMailbox.DrainIfReady()
	if state.HasConfig {
		s.handleWSEvent(ctx, controlplane.Event{Type: controlplane.EventSyncConfig, Config: state.Config, TrafficStatsMode: state.TrafficStatsMode, TrafficStatsInterval: state.TrafficStatsInterval})
	} else if state.HasTrafficStatsSettings {
		s.handleWSEvent(ctx, controlplane.Event{Type: controlplane.EventSyncConfig, TrafficStatsMode: state.TrafficStatsMode, TrafficStatsInterval: state.TrafficStatsInterval})
	}
	if state.ExplicitClear {
		s.handleWSEvent(ctx, controlplane.Event{Type: controlplane.EventSyncUserDelta, DeltaAction: "remove", DeltaUsers: s.lastUsers})
	} else if state.HasUsers {
		s.handleWSEvent(ctx, controlplane.Event{Type: controlplane.EventSyncUsers, Users: state.Users})
		if s.emptyUserSyncStreak > 0 || s.wsResyncPending.Load() {
			// A deferred full clear cannot serve as a baseline for subsequent adds.
			s.machineMailbox.UpdateBaseline(s.lastUsers)
		}
	}
	if state.HasDevices {
		s.handleWSEvent(ctx, controlplane.Event{Type: controlplane.EventSyncDevices, DeviceUsers: state.DeviceUsers})
	}
	if state.NeedsReconcile {
		s.requestWSResync(ctx, "machine_mailbox_reconcile")
	}
}

func (s *Service) requestWSResync(ctx context.Context, reason string) {
	s.revision++
	s.wsResyncPending.Store(true)
	if s.nodeLog != nil {
		s.nodeLog.Warn("ws state may be stale, scheduling REST reconciliation", "reason", reason)
	} else {
		nlog.Core().Warn("ws state may be stale, scheduling REST reconciliation", "reason", reason)
	}
	s.pullViaAPIAsync(ctx)
}

func (s *Service) wsMetrics() map[string]interface{} {
	status := monitor.Collect()
	m := s.buildMetrics(status)
	m["kernel_status"] = s.kernel.IsRunning()
	return m
}

// handleWSStatus reacts to WS connectivity changes.

// - On disconnect: record timestamp, immediately REST poll.
// - On reconnect: clear disconnect timestamp, REST poll to catch missed events.
func (s *Service) handleWSStatus(ctx context.Context, status controlplane.StatusChange) {
	if status.NeedsResync {
		s.revision++
		s.wsResyncPending.Store(true)
	}
	if status.Connected {
		s.metricsMu.Lock()
		s.wsDisconnectAt = time.Time{}
		s.metricsMu.Unlock()
		// Use nodeLog if available, otherwise core
		if s.nodeLog != nil {
			s.nodeLog.Info("ws connected")
		} else {
			nlog.Core().Info("ws connected")
		}
		// Mark snapshot dirty and immediately push device/connection state so
		// the panel recovers fresh node state right after WS reconnection.
		if s.tracker != nil {
			s.tracker.MarkAliveDirty()
		}
		s.sendDeviceBatch()
		// After reconnect, proactively pull once to ensure we haven't missed
		// any updates during the disconnection window.
		s.wsResyncPending.Store(true)
		s.pullViaAPIAsync(ctx)
	} else {
		s.metricsMu.Lock()
		if s.wsDisconnectAt.IsZero() {
			s.wsDisconnectAt = time.Now()
		}
		s.metricsMu.Unlock()
		if s.nodeLog != nil {
			s.nodeLog.Info("ws disconnected")
		} else {
			nlog.Core().Info("ws disconnected")
		}
		// Clear global device state on disconnect
		s.kernel.ClearGlobalDevices()
		s.pullViaAPIAsync(ctx)
	}
}

// wsDiscovery periodically checks WS availability:
//
//  1. REST-only mode (wsClient == nil): Re-handshake to check if panel now has
//     WS enabled. If so, create and start a WS client. This handles the case
//     where WS was not enabled at startup but enabled later.
//
//  2. WS disconnected for >10 min: Re-handshake to check if WS config changed.
//     If WS is now disabled, stop the WS client and switch to REST-only.
//     If WS config changed (different URL/channel), restart with new config.
func (s *Service) wsDiscovery(ctx context.Context) {
	if !s.source.SupportsDiscovery() {
		return
	}

	needsCheck := false
	if s.wsClient == nil {
		needsCheck = true
		nlog.Core().Debug("push discovery: no push client, checking if control plane enabled push")
	} else if !s.wsDisconnectAt.IsZero() && time.Since(s.wsDisconnectAt) > 10*time.Minute {
		needsCheck = true
		nlog.Core().Debug("push discovery: push disconnected for >10min, re-checking")
	}
	if !needsCheck {
		return
	}

	pushClient, err := s.source.Discover(ctx, s.wsMetrics, s.wsEvents, s.wsStatusCh)
	if err != nil {
		nlog.Core().Debug("push discovery failed", "error", err)
		return
	}
	if s.source.SupportsPolling() {
		s.pullViaAPIAsync(ctx)
	}

	if pushClient != nil {
		if s.wsClient == nil {
			nlog.Core().Info("push discovery: control plane enabled push, creating client")
			s.metricsMu.Lock()
			s.wsClient = pushClient
			s.wsDisconnectAt = time.Time{}
			s.metricsMu.Unlock()
			s.startWSClient(ctx)
		}
	} else if s.wsClient != nil {
		nlog.Core().Info("push discovery: control plane disabled push, switching to polling")
		if s.wsCancel != nil {
			s.wsCancel()
		}
		s.metricsMu.Lock()
		s.wsClient = nil
		s.wsDisconnectAt = time.Time{}
		s.metricsMu.Unlock()
		s.wsCancel = nil
	}
}

// handleWSEvent processes data events received via WebSocket
func (s *Service) handleWSEvent(ctx context.Context, event controlplane.Event) {
	if event.Type != controlplane.EventSyncDevices {
		s.revision++
	}
	switch event.Type {
	case controlplane.EventPullUsers:
		s.requestWSResync(ctx, "panel_requested_full_users")
	case controlplane.EventSyncConfig:
		s.applyTrafficStatsSettings(event.TrafficStatsMode)
		if event.Config == nil {
			return
		}
		newConfigHash := computeConfigHash(event.Config)
		if newConfigHash == s.lastConfigHash {
			return
		}
		if err := validateNodeRuntime(s.cfg, s.kernel.Protocols(), event.Config, s.cert.TLSCert()); err != nil {
			nlog.Core().Warn("ws config validation failed, ignoring update", "error", err)
			return
		}
		// Initialize nodeLog on first config
		if s.nodeLog == nil {
			s.nodeLog = nlog.ForNode(event.Config.Protocol, event.Config.ServerPort)
		}
		s.nodeLog.Info(fmt.Sprintf("config updated, %d users", len(event.Users)))
		s.metricsMu.Lock()
		s.lastConfig = event.Config
		s.metricsMu.Unlock()
		s.lastConfigHash = newConfigHash
		s.applyRemoteOverrides(ctx, event.Config)
		s.applyChanges(ctx, true, false)

	case controlplane.EventSyncUsers:
		if event.Users == nil {
			return
		}
		if len(event.Users) > 0 {
			s.emptyUserSyncStreak = 0
		}
		newHash := computeUserHash(event.Users)
		if newHash == s.lastUserHash {
			return
		}
		if s.nodeLog != nil {
			s.nodeLog.Info(fmt.Sprintf("users updated, %d users", len(event.Users)))
		}
		s.applyUserUpdate(ctx, event.Users, newHash)

	case controlplane.EventSyncUserDelta:
		if len(event.DeltaUsers) == 0 {
			return
		}
		if s.nodeLog != nil {
			s.nodeLog.Info(fmt.Sprintf("users delta: %s, %d users", event.DeltaAction, len(event.DeltaUsers)))
		}
		s.emptyUserSyncStreak = 0
		s.applyUserDelta(ctx, event.DeltaAction, event.DeltaUsers)

	case controlplane.EventSyncDevices:
		// Sync global device state
		if event.DeviceUsers != nil {
			s.kernel.UpdateGlobalDevices(event.DeviceUsers)
		}

	default:
		nlog.Core().Debug(fmt.Sprintf("unknown ws event: %v", event.Type))
	}
}

// pullViaAPIAsync fetches config/users from the panel API in a background
// goroutine and sends the result to pullResults for the main goroutine to apply.
func (s *Service) pullViaAPIAsync(ctx context.Context) {
	if s.source == nil || !s.source.SupportsPolling() {
		return
	}
	if !s.pullActive.CompareAndSwap(false, true) {
		nlog.Core().Debug("pull already in progress, skipping")
		return
	}
	if s.pullBackoff.shouldSkip() {
		nlog.Core().Debug("skipping pull due to backoff")
		s.pullActive.Store(false)
		return
	}

	currentConfigHash := s.lastConfigHash
	revision := s.revision
	force := s.wsResyncPending.Load() || s.emptyUserSyncStreak > 0

	go func() {
		if reset, ok := s.source.(interface{ ResetETags() }); ok && force {
			reset.ResetETags()
		}
		snapshot, err := s.source.Poll(ctx)
		if err != nil {
			s.pullActive.Store(false)
			nlog.Core().Error("poll control plane failed", "error", err)
			s.pullBackoff.onFailure()
			return
		}
		s.pullBackoff.onSuccess()

		result := pullResult{revision: revision}
		if snapshot.Config != nil {
			result.trafficStatsMode = snapshot.TrafficStatsMode
			result.trafficStatsInterval = snapshot.TrafficStatsInterval
			result.config = snapshot.Config
			result.configHash = computeConfigHash(snapshot.Config)
			if result.configHash == currentConfigHash {
				result.config = nil
			}
		}
		if snapshot.Users != nil {
			result.users = snapshot.Users
			result.userHash = computeUserHash(snapshot.Users)
		}

		select {
		case s.pullResults <- result:
		case <-ctx.Done():
		}
	}()
}

// applyPullResult processes the result of an async pullViaAPI on the main goroutine.
func (s *Service) applyPullResult(ctx context.Context, result pullResult) {
	s.pullActive.Store(false)
	if result.revision != s.revision {
		// A newer WS event overtook this request. Do not reinstate stale users or diagnostics.
		s.wsResyncPending.Store(true)
		s.pullViaAPIAsync(ctx)
		return
	}
	s.wsResyncPending.Store(false)
	configChanged := false

	s.applyTrafficStatsSettings(result.trafficStatsMode)

	if result.config != nil {
		if err := validateNodeRuntime(s.cfg, s.kernel.Protocols(), result.config, s.cert.TLSCert()); err != nil {
			nlog.Core().Warn("runtime config validation failed", "error", err)
			s.wsResyncPending.Store(true)
			result.config = nil
		} else {
			configChanged = true
			// Initialize or update node logger
			if s.nodeLog == nil {
				s.nodeLog = nlog.ForNode(result.config.Protocol, result.config.ServerPort)
			}
			s.nodeLog.Info(fmt.Sprintf("config updated, %d users", len(s.lastUsers)))
			s.metricsMu.Lock()
			s.lastConfig = result.config
			s.metricsMu.Unlock()
			s.lastConfigHash = result.configHash
			if s.applyRemoteOverrides(ctx, result.config) {
				configChanged = true
			}
		}
	}

	if result.users != nil {
		if len(result.users) > 0 {
			s.emptyUserSyncStreak = 0
		}
		usersChanged := result.userHash != s.lastUserHash

		if usersChanged && !configChanged {
			s.applyUserUpdate(ctx, result.users, result.userHash)
		} else if usersChanged {
			// Config-change path: applyChanges below will (re)start or stop the
			// kernel using s.lastUsers, so a transient empty user list here must
			// be guarded the same way applyUserUpdate guards it — otherwise a
			// panel hiccup that coincides with a config or cert change wipes all
			// users, bypassing the empty-sync protection. ignoreEmptyUserSync is
			// only called on this branch (applyUserUpdate does its own on the
			// other), so the streak is never double-counted.
			if !s.ignoreEmptyUserSync(result.users) {
				s.updateUserState(result.users)
			}
		}
	}

	if configChanged {
		s.applyChanges(ctx, true, false)
	}
	if result.users != nil && s.machineMailbox != nil {
		s.machineMailbox.UpdateBaseline(s.lastUsers)
	}
}

// ─── User state helpers ─────────────────────────────────────────────────────

func (s *Service) updateUserState(users []model.UserSpec) {
	if users == nil {
		users = []model.UserSpec{}
	}
	_, _ = s.prepareUserState(users)
}

func (s *Service) prepareUserState(users []model.UserSpec) (prevUsers []model.UserSpec, prevHash string) {
	if users == nil {
		users = []model.UserSpec{}
	}

	s.metricsMu.RLock()
	prevUsers = append([]model.UserSpec(nil), s.lastUsers...)
	s.metricsMu.RUnlock()
	prevHash = s.lastUserHash

	s.limiter.UpdateUsers(users)
	s.speedTracker.UpdateBuckets()

	s.metricsMu.Lock()
	s.lastUsers = append([]model.UserSpec(nil), users...)
	s.metricsMu.Unlock()
	s.lastUserHash = computeUserHash(users)
	return prevUsers, prevHash
}

func (s *Service) restoreUserState(users []model.UserSpec, hash string) {
	s.wsResyncPending.Store(true)
	if users == nil {
		users = []model.UserSpec{}
	}
	s.limiter.UpdateUsers(users)
	s.speedTracker.UpdateBuckets()
	s.metricsMu.Lock()
	s.lastUsers = append([]model.UserSpec(nil), users...)
	s.metricsMu.Unlock()
	s.lastUserHash = hash
}

// startKernel starts (or restarts) the kernel with the given config/users and
// records the successfully applied state. Returns false on error.
func (s *Service) startKernel(nc *model.NodeSpec, users []model.UserSpec) bool {
	tls := s.cert.TLSCert()
	if err := s.kernel.Start(nc, users, tls); err != nil {
		nlog.Core().Error("failed to start kernel", "error", err)
		return false
	}

	s.appliedTLS = tls
	if s.tracker != nil {
		s.tracker.ResetTrafficBaseline()
	}
	s.appliedState.Config = nc
	s.appliedState.Users = users

	// Initialize node logger on first successful start
	if s.nodeLog == nil {
		s.nodeLog = nlog.ForNode(nc.Protocol, nc.ServerPort)
	}
	s.speedTracker.SetLogCallback(func(msg string) {
		fullMsg := fmt.Sprintf("speedtracker: %s active_limiters=%d", msg, s.speedTracker.LimitedUserCount())
		s.nodeLog.Info(fullMsg)
	})
	s.nodeLog.Info(fmt.Sprintf("started, %d users", len(users)))
	return true
}

// ─── User update entry points ───────────────────────────────────────────────

// emptyUserSyncThreshold is how many consecutive empty full-sync responses must
// be observed before the node accepts a full user wipe. This protects against a
// single transient empty response from the panel (DB/cache hiccup, brief
// redeploy, group reassignment) clearing every inbound user — which otherwise
// surfaces as mass "invalid request user id" until the node is restarted — while
// still converging to an intentional "all users removed" within a few cycles.
const emptyUserSyncThreshold = 3

// ignoreEmptyUserSync guards a full user-set replacement against a transient
// empty response. It returns true when the caller should drop this update and
// keep the current snapshot. A genuine "all users removed" still takes effect
// once emptyUserSyncThreshold consecutive empty responses have been observed.
// Only called from the main service goroutine, so the streak needs no locking.
func (s *Service) ignoreEmptyUserSync(users []model.UserSpec) bool {
	if len(users) > 0 {
		s.emptyUserSyncStreak = 0
		return false
	}

	s.metricsMu.RLock()
	had := len(s.lastUsers)
	s.metricsMu.RUnlock()
	if had == 0 {
		// Already empty — nothing to protect, let it pass through normally.
		return false
	}

	s.emptyUserSyncStreak++
	if s.emptyUserSyncStreak < emptyUserSyncThreshold {
		msg := fmt.Sprintf("ignoring empty user sync (had %d users, %d/%d), keeping previous snapshot",
			had, s.emptyUserSyncStreak, emptyUserSyncThreshold)
		if s.nodeLog != nil {
			s.nodeLog.Warn(msg)
		} else {
			nlog.Core().Warn(msg)
		}
		return true
	}

	msg := fmt.Sprintf("accepting empty user sync after %d consecutive confirmations", s.emptyUserSyncStreak)
	if s.nodeLog != nil {
		s.nodeLog.Warn(msg)
	} else {
		nlog.Core().Warn(msg)
	}
	s.emptyUserSyncStreak = 0
	return false
}

// applyUserUpdate replaces the full user set and hot-swaps the kernel.
// Called from WS sync.users and REST polling.
func (s *Service) applyUserUpdate(ctx context.Context, users []model.UserSpec, newHash string) {
	if s.ignoreEmptyUserSync(users) {
		return
	}

	// Record the new user set (limiter + snapshot) BEFORE deciding how to apply
	// it to the kernel. This matters when the node started with zero users and
	// the kernel is not running yet: the update must be based on the incoming
	// users, not the (empty) previous snapshot. Doing this first also gives us
	// prevUsers/prevHash for rollback.
	prevUsers, prevHash := s.prepareUserState(users)

	// Kernel not yet running (e.g. first user arriving after a zero-user start):
	// start it fresh with the new user set instead of dropping the update.
	if !s.kernel.IsRunning() {
		if s.lastConfig == nil || len(users) == 0 {
			// No config yet, or genuinely no users to run — keep the recorded
			// snapshot and wait for a config/user update to start the kernel.
			if newHash != "" {
				s.lastUserHash = newHash
			}
			return
		}
		if !s.startKernel(s.lastConfig, users) {
			s.restoreUserState(prevUsers, prevHash)
			return
		}
		if newHash != "" {
			s.lastUserHash = newHash
		}
		return
	}

	if _, ok := s.kernel.(trafficCollector); ok && len(users) == 0 {
		s.stopKernel()
		s.appliedState.Users = nil
		return
	}
	if s.tracker != nil {
		s.trackAndEnforce(ctx)
	}
	added, removed, err := s.kernel.UpdateUsers(users)
	if err != nil {
		nlog.Core().Warn(fmt.Sprintf("UpdateUsers failed, restarting kernel: %v", err))
		if !s.startKernel(s.lastConfig, users) {
			s.restoreUserState(prevUsers, prevHash)
		}
		return
	}
	if newHash != "" {
		s.lastUserHash = newHash
	}
	if !s.kernel.IsRunning() {
		s.clearTrackedConnections()
	}
	s.appliedState.Users = users
	if removed > 0 && s.tracker != nil {
		s.trackAndEnforce(ctx)
	}
	if s.nodeLog != nil && (added > 0 || removed > 0) {
		s.nodeLog.Info(fmt.Sprintf("users updated: +%d -%d", added, removed))
	}
}

// applyUserDelta applies an incremental user change (add or remove) directly
// via the kernel's atomic user API. Kernel updates run before updateUserState.
func (s *Service) applyUserDelta(ctx context.Context, action string, deltaUsers []model.UserSpec) {
	switch action {
	case "add":
		// Defensive check for empty or nil deltaUsers
		if len(deltaUsers) == 0 {
			return
		}
		merged := mergeUsers(s.lastUsers, deltaUsers)

		// Kernel not running yet (e.g. first users arriving via a delta after a
		// zero-user start): start it fresh with the merged set instead of
		// dropping the delta.
		if !s.kernel.IsRunning() {
			prevUsers, prevHash := s.prepareUserState(merged)
			if s.lastConfig == nil || len(merged) == 0 {
				return
			}
			if !s.startKernel(s.lastConfig, merged) {
				s.restoreUserState(prevUsers, prevHash)
			}
			return
		}

		replacements := make(map[int]string, len(deltaUsers))
		for _, delta := range deltaUsers {
			replacements[delta.ID] = delta.UUID
		}
		for _, old := range s.lastUsers {
			if uuid, ok := replacements[old.ID]; ok && uuid != old.UUID {
				// Rotate the only user without stopping the inbound between operations.
				s.applyUserUpdate(ctx, merged, "")
				return
			}
		}

		prevUsers, prevHash := s.prepareUserState(merged)
		added, err := s.kernel.AddUsers(deltaUsers)
		if err != nil {
			nlog.Core().Warn(fmt.Sprintf("AddUsers failed: %v, falling back to UpdateUsers", err))
			if _, _, err := s.kernel.UpdateUsers(merged); err != nil {
				nlog.Core().Error(fmt.Sprintf("UpdateUsers fallback failed: %v", err))
				s.restoreUserState(prevUsers, prevHash)
				return
			}
		}
		s.appliedState.Users = merged
		if s.nodeLog != nil && added > 0 {
			s.nodeLog.Info(fmt.Sprintf("users added: +%d", added))
		}

	case "remove":
		// Defensive check for empty or nil deltaUsers
		if deltaUsers == nil || len(deltaUsers) == 0 {
			return
		}
		filtered := subtractUsers(s.lastUsers, deltaUsers)

		if !s.kernel.IsRunning() {
			return
		}

		if s.tracker != nil {
			s.trackAndEnforce(ctx)
		}
		prevUsers, prevHash := s.prepareUserState(filtered)
		if _, ok := s.kernel.(trafficCollector); ok && len(filtered) == 0 {
			s.stopKernel()
			s.appliedState.Users = nil
			return
		}
		removed, err := s.kernel.RemoveUsers(deltaUsers)
		if err != nil {
			nlog.Core().Warn(fmt.Sprintf("RemoveUsers failed: %v, falling back to UpdateUsers", err))
			if _, _, err := s.kernel.UpdateUsers(filtered); err != nil {
				nlog.Core().Error(fmt.Sprintf("UpdateUsers fallback failed: %v", err))
				s.restoreUserState(prevUsers, prevHash)
				return
			}
		}
		if !s.kernel.IsRunning() {
			s.clearTrackedConnections()
		}
		s.appliedState.Users = filtered
		if s.tracker != nil {
			s.trackAndEnforce(ctx)
		}
		if s.nodeLog != nil && removed > 0 {
			s.nodeLog.Info(fmt.Sprintf("users removed: -%d", removed))
		}

	default:
		nlog.Core().Warn(fmt.Sprintf("unknown user delta action: %s", action))
	}
}

// mergeUsers overlays deltaUsers onto base (keyed by ID). New users are
// appended, existing users have their properties overwritten.
func mergeUsers(base, delta []model.UserSpec) []model.UserSpec {
	// Handle nil slices
	if base == nil {
		base = []model.UserSpec{}
	}
	if delta == nil {
		return base
	}

	m := make(map[int]model.UserSpec, len(base))
	for _, u := range base {
		m[u.ID] = u
	}
	for _, u := range delta {
		m[u.ID] = u
	}
	out := make([]model.UserSpec, 0, len(m))
	for _, u := range m {
		out = append(out, u)
	}
	return out
}

// subtractUsers returns base with all users in delta removed.
func subtractUsers(base, delta []model.UserSpec) []model.UserSpec {
	if base == nil {
		return nil
	}
	if delta == nil || len(delta) == 0 {
		return base
	}
	removeSet := make(map[int]struct{}, len(delta))
	for _, u := range delta {
		removeSet[u.ID] = struct{}{}
	}
	out := make([]model.UserSpec, 0, len(base))
	for _, u := range base {
		if _, ok := removeSet[u.ID]; !ok {
			out = append(out, u)
		}
	}
	return out
}

// applyChanges applies config changes to the kernel. User-only changes are
// handled by applyUserUpdate/applyUserDelta directly via the atomic user API.
func (s *Service) applyChanges(ctx context.Context, configChanged, usersChanged bool) {
	if !configChanged {
		return
	}

	if s.lastConfig == nil || len(s.lastUsers) == 0 {
		if len(s.lastUsers) == 0 {
			s.stopKernel()
			s.appliedState.Users = nil
		}
		return
	}

	// If config changed, delegate to kernel.Reload. The kernel implementation
	// decides whether to hot-swap users, reconstruct inbounds, or restart itself.
	if s.kernel.IsRunning() {
		if s.tracker != nil {
			s.trackAndEnforce(ctx)
		}
		tls := s.cert.TLSCert()
		if err := s.kernel.Reload(s.lastConfig, s.lastUsers, tls); err == nil {
			s.appliedTLS = tls
			s.appliedState.Config = s.lastConfig
			s.appliedState.Users = s.lastUsers
			if s.nodeLog != nil {
				s.nodeLog.Info(fmt.Sprintf("config updated, %d users", len(s.lastUsers)))
			}
			return
		} else {
			nlog.Core().Warn("reload failed, restarting", "error", err)
		}
	}
	if !s.startKernel(s.lastConfig, s.lastUsers) {
		s.metricsMu.Lock()
		s.lastConfig = s.appliedState.Config
		s.metricsMu.Unlock()
		s.lastConfigHash = ""
		s.restoreUserState(s.appliedState.Users, computeUserHash(s.appliedState.Users))
	}
}

type trafficCollector interface{ StopAndCollect() map[int][2]int64 }

func (s *Service) stopKernel() {
	if collector, ok := s.kernel.(trafficCollector); ok && s.kernel.IsRunning() {
		traffic := collector.StopAndCollect()
		if s.tracker != nil {
			s.tracker.ProcessWithUserConns(traffic, map[int]map[string]bool{}, map[int]int{}, 0)
		}
	} else {
		if s.tracker != nil && s.kernel.IsRunning() {
			s.trackAndEnforce(context.Background())
		}
		s.kernel.Stop()
	}
	s.clearTrackedConnections()
	if s.tracker != nil {
		s.tracker.ResetTrafficBaseline()
	}
}

func (s *Service) clearTrackedConnections() {
	if s.tracker == nil {
		return
	}
	sample := s.tracker.CurrentConnectionSnapshot()
	if sample.UserConns == nil || len(sample.Alive) > 0 || len(sample.UserConns) > 0 || s.tracker.ActiveConnections() > 0 {
		s.tracker.ProcessWithUserConns(nil, map[int]map[string]bool{}, map[int]int{}, 0)
	}
}

func (s *Service) trackAndEnforce(ctx context.Context) {
	if !s.kernel.IsRunning() {
		s.clearTrackedConnections()
		return
	}

	traffic, aliveIPs, userConns, connCount, err := s.kernel.GetUserTraffic(ctx)
	if err != nil {
		nlog.Core().Debug("get user traffic failed", "error", err)
		return
	}

	s.tracker.ProcessWithUserConns(traffic, aliveIPs, userConns, connCount)

	// Only log stats if there's actual traffic or connections
	if connCount > 0 || len(traffic) > 0 {
		if s.nodeLog != nil {
			s.nodeLog.Debug(fmt.Sprintf("tracker: %d conns, %d users online", connCount, len(traffic)))
		} else {
			nlog.TrackerStats(connCount, len(traffic))
		}
	}
}

// pushReportAsync sends the report in a background goroutine so the select
// loop is never blocked by slow HTTP. Only one push runs at a time.
func (s *Service) pushReportAsync() {
	if !s.sink.SupportsReporting() {
		return
	}
	if !s.pushActive.CompareAndSwap(false, true) {
		nlog.Core().Debug("push already in progress, skipping")
		return
	}
	if s.pushBackoff.shouldSkip() {
		nlog.Core().Debug("skipping report due to backoff")
		s.pushActive.Store(false)
		return
	}

	s.expireDiagnosticConsent(time.Now())
	ctx, cancel := context.WithCancel(context.Background())
	s.pushCancel = cancel
	done := make(chan struct{})
	s.pushDone = done
	payload := s.prepareReport(ctx)
	go func() {
		defer close(done)
		defer cancel()
		defer s.pushActive.Store(false)
		if !s.sendReport(payload) {
			s.pushBackoff.onFailure()
			return
		}
		s.pushBackoff.onSuccess()
	}()
}

func (s *Service) prepareReport(ctx context.Context) controlplane.ReportPayload {
	now := time.Now()
	s.activateReport(now)
	traffic, id, retrying := s.takeTrafficReport()
	stats := s.takeTrafficStats(retrying, traffic, now)
	if id == "" && len(stats) > 0 {
		s.reportMu.Lock()
		id = s.nextReportIDLocked()
		s.reportMu.Unlock()
	}
	recordAt := now.Unix()
	if retrying {
		s.reportMu.Lock()
		recordAt = s.retryRecordAt
		s.reportMu.Unlock()
	} else if id != "" {
		// Reserve the report before starting network I/O. The main loop can
		// now revoke unsent diagnostics even while a send is in progress.
		s.reportMu.Lock()
		s.reserveReportLocked(id, recordAt, traffic, stats)
		s.reportMu.Unlock()
		s.persistReport(billingPacket{id, recordAt, traffic})
	}
	sample := s.tracker.CurrentConnectionSnapshot()
	status := monitor.Collect()
	metrics := s.buildMetrics(status)
	metrics["kernel_status"] = s.kernel.IsRunning()
	return controlplane.ReportPayload{
		Context: ctx, RecordAt: recordAt, ReportID: id, SnapshotVersion: sample.Version,
		Traffic: traffic, TrafficStats: stats, Alive: sample.Alive, Online: sample.Online, UserConns: sample.UserConns,
		CPU: status.CPU, Mem: [2]uint64{status.MemTotal, status.MemUsed}, Swap: [2]uint64{status.SwapTotal, status.SwapUsed}, Disk: [2]uint64{status.DiskTotal, status.DiskUsed}, Metrics: metrics,
	}
}

func (s *Service) sendReport(payload controlplane.ReportPayload) bool {
	if err := s.sink.Report(payload); err != nil {
		nlog.Core().Warn("failed to push report", "error", err)
		return false
	}
	s.clearRetryTraffic(payload.ReportID, true)
	if len(payload.Traffic) > 0 {
		s.removeReport(payload.ReportID)
	}
	nlog.ReportPushed(len(payload.Traffic), len(payload.Online))
	return true
}

func (s *Service) pushReportSync() {
	if !s.sink.SupportsReporting() {
		return
	}
	s.expireDiagnosticConsent(time.Now())
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	if s.pushCancel != nil {
		s.pushCancel()
	}
	if s.pushDone != nil {
		select {
		case <-s.pushDone:
		case <-ctx.Done():
			s.saveTail()
			return
		}
	}
	// Preserve the tail separately if an older packet is already pending.
	// Each retry uses the latest (cleared) connection snapshot.
	s.reportMu.Lock()
	pending := s.retryReportID != "" || len(s.backlog) > 0
	s.reportMu.Unlock()
	if pending {
		s.saveTail()
	}
	for ctx.Err() == nil {
		payload := s.prepareReport(ctx)
		if !s.sendReport(payload) {
			return
		}
		// Archiving the remaining expired records must not produce an extra
		// status-only send after a successful final report.
		s.activateReport(time.Now())
		s.reportMu.Lock()
		more := s.retryReportID != ""
		s.reportMu.Unlock()
		if !more {
			return
		}
	}
}

// buildMetrics aggregates node-level metrics to be reported to the panel.
// This includes active connections, per-core CPU, GC stats, API call stats,
// WebSocket status, and limiter hit counts.
func (s *Service) buildMetrics(status monitor.Status) map[string]interface{} {
	s.metricsMu.RLock()
	lastUsers := s.lastUsers
	wsClient := s.wsClient
	s.metricsMu.RUnlock()

	m := make(map[string]interface{})
	online := s.tracker.CurrentOnline()

	m["uptime"] = status.Uptime
	m["goroutines"] = status.Goroutines

	// Build/runtime identity — surfaced in the panel's backend-management UI so
	// operators can see each backend's version and decide whether to upgrade.
	m["version"] = buildinfo.Version
	m["build_time"] = buildinfo.BuildTime
	m["commit"] = buildinfo.Commit
	m["kernel"] = s.cfg.Kernel.Type
	m["arch"] = runtime.GOARCH
	// Detected public IPs (dual-stack: IPv4 + IPv6) for the panel's IP display.
	if ips := publicip.Get(); len(ips) > 0 {
		m["public_ips"] = ips
	}

	// Active connections (last measured during tracker.Process()).
	m["active_connections"] = s.tracker.ActiveConnections()
	m["total_connections"] = s.tracker.TotalConnections()
	m["active_users"] = len(online)
	m["total_users"] = len(lastUsers)

	// Speed
	m["inbound_speed"] = s.tracker.InboundSpeed()
	m["outbound_speed"] = s.tracker.OutboundSpeed()

	// Per-core CPU usage (if available).
	if len(status.CPUPerCore) > 0 {
		m["cpu_per_core"] = status.CPUPerCore
	}

	m["load"] = map[string]interface{}{
		"load1":  status.Load1,
		"load5":  status.Load5,
		"load15": status.Load15,
	}

	// Speed Limiter metrics
	m["speed_limiter"] = map[string]interface{}{
		"has_limits":    s.speedTracker.HasLimits(),
		"limited_users": s.speedTracker.LimitedUserCount(),
	}

	// GC metrics.
	m["gc"] = map[string]interface{}{
		"num_gc":        status.NumGC,
		"last_pause_ms": status.LastPauseMS,
	}

	// API metrics.
	api := s.source.Metrics()
	m["api"] = map[string]interface{}{
		"success": api.Success,
		"failure": api.Failure,
	}

	// WebSocket status.
	wsEnabled := wsClient != nil
	wsConnected := wsEnabled && wsClient.IsConnected()
	m["ws"] = map[string]interface{}{
		"enabled":   wsEnabled,
		"connected": wsConnected,
	}

	// Limiter metrics.
	lm := s.limiter.SnapshotMetrics()
	m["limits"] = map[string]interface{}{
		"device_limit_events": lm.DeviceLimitEvents,
		"speed_limited_users": s.speedTracker.LimitedUserCount(),
	}

	return m
}

// computeConfigHash returns a deterministic hash of the node config.
// It uses JSON marshaling to ensure all fields are captured, ensuring that
// any configuration change correctly triggers a kernel reload.
func computeConfigHash(cfg *model.NodeSpec) string {
	if cfg == nil {
		return ""
	}
	h := sha256.New()
	// We marshal the entire config to be safe. Node config updates are low-frequency,
	// so the robustness of capturing all fields outweighs the micro-performance of manual hashing.
	data, _ := json.Marshal(cfg)
	h.Write(data)
	return fmt.Sprintf("%x", h.Sum(nil))
}

// computeUserHash returns a deterministic hash of the user list for change detection.
// Uses direct byte encoding instead of binary.Write to avoid reflection overhead.
func computeUserHash(users []model.UserSpec) string {
	sorted := make([]model.UserSpec, len(users))
	copy(sorted, users)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].ID < sorted[j].ID })

	h := sha256.New()
	var buf [8]byte
	for _, u := range sorted {
		binary.LittleEndian.PutUint64(buf[:], uint64(u.ID))
		h.Write(buf[:])
		io.WriteString(h, u.UUID)
		binary.LittleEndian.PutUint64(buf[:], uint64(u.SpeedLimit))
		h.Write(buf[:])
		binary.LittleEndian.PutUint64(buf[:], uint64(u.DeviceLimit))
		h.Write(buf[:])
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}

// ─── Device management ──────────────────────────────────────────────────

// sendDeviceBatch reports local device snapshot to panel via WS.
func (s *Service) sendDeviceBatch() {
	if s.wsClient == nil || !s.wsClient.IsConnected() || s.tracker == nil || s.sink == nil {
		return
	}

	sample := s.tracker.FlushConnectionSnapshot()
	devices := sample.Alive
	// A nil snapshot means no IP/count change since the last flush
	if devices == nil {
		nlog.Core().Debug("device snapshot unchanged, skipping")
		return
	}
	if !s.sink.ReportDevices(s.wsClient, devices, sample.UserConns, sample.Version) {
		s.tracker.MarkAliveDirty()
		return
	}
	nlog.Core().Debug("device snapshot sent", "users", len(devices))
}

// reportDevices periodically reports device snapshot to panel.
func (s *Service) reportDevices() {
	s.sendDeviceBatch()
}

// ─── Runtime validation ─────────────────────────────────────────────────

func validateNodeRuntime(cfg *config.Config, kcfgSupported []string, spec *model.NodeSpec, tls kernel.TLSCert) error {
	if spec == nil {
		return fmt.Errorf("node spec is nil")
	}
	if !containsString(kcfgSupported, spec.Protocol) {
		return fmt.Errorf("protocol %q is not supported by kernel %q", spec.Protocol, cfg.Kernel.Type)
	}
	if err := validateTLSRequirements(spec, tls, cfgKernelType(cfg)); err != nil {
		return err
	}
	if err := validateRuntimeCertConfig(spec); err != nil {
		return err
	}
	return nil
}

func validateTLSRequirements(spec *model.NodeSpec, tls kernel.TLSCert, kernelType string) error {
	needsCert := false
	switch spec.Protocol {
	case "hysteria", "hysteria2", "tuic", "anytls":
		needsCert = true
	case "trojan":
		if spec.TLS != 2 {
			needsCert = true
		}
	}
	if needsCert && !hasUsableTLSConfig(spec, tls) {
		return fmt.Errorf("protocol %q requires TLS certificate files", spec.Protocol)
	}
	if spec.TLS == 2 {
		if err := validateRealityRequirements(spec, kernelType); err != nil {
			return err
		}
	}
	return nil
}

func hasUsableTLSConfig(spec *model.NodeSpec, tls kernel.TLSCert) bool {
	if tls.HasCert() {
		return true
	}
	if spec == nil || spec.CertConfig == nil {
		return false
	}
	mode := strings.ToLower(strings.TrimSpace(spec.CertConfig.CertMode))
	switch mode {
	case "self":
		return true
	case "content":
		return strings.TrimSpace(spec.CertConfig.CertContent) != "" && strings.TrimSpace(spec.CertConfig.KeyContent) != ""
	case "file":
		return strings.TrimSpace(spec.CertConfig.CertFile) != "" && strings.TrimSpace(spec.CertConfig.KeyFile) != ""
	case "http":
		return strings.TrimSpace(spec.CertConfig.Domain) != ""
	case "dns":
		return strings.TrimSpace(spec.CertConfig.Domain) != "" && strings.TrimSpace(spec.CertConfig.DNSProvider) != ""
	default:
		return false
	}
}

func validateRuntimeCertConfig(spec *model.NodeSpec) error {
	if spec == nil || spec.CertConfig == nil {
		return nil
	}
	mode := strings.ToLower(strings.TrimSpace(spec.CertConfig.CertMode))
	if mode != "dns" {
		return nil
	}
	provider := strings.TrimSpace(spec.CertConfig.DNSProvider)
	if provider == "" {
		return fmt.Errorf("dns cert mode requires cert_config.dns_provider")
	}
	if _, ok := dnsproviders.Get(provider); !ok {
		return fmt.Errorf("unsupported cert_config.dns_provider %q (supported: %s)", provider, strings.Join(dnsproviders.CanonicalNames(), ", "))
	}
	return nil
}

func validateRealityRequirements(spec *model.NodeSpec, _ string) error {
	if spec.TLSSettings == nil {
		return fmt.Errorf("reality tls requires tls_settings")
	}
	privateKey := strings.TrimSpace(stringValue(spec.TLSSettings["private_key"]))
	serverName := strings.TrimSpace(stringValue(spec.TLSSettings["server_name"]))
	dest := strings.TrimSpace(stringValue(spec.TLSSettings["dest"]))
	if privateKey == "" {
		return fmt.Errorf("reality tls requires tls_settings.private_key")
	}
	if serverName == "" && dest == "" {
		return fmt.Errorf("reality tls requires tls_settings.server_name or tls_settings.dest")
	}
	return nil
}

func cfgKernelType(cfg *config.Config) string {
	if cfg == nil {
		return ""
	}
	return strings.ToLower(strings.TrimSpace(cfg.Kernel.Type))
}

func containsString(items []string, target string) bool {
	for _, item := range items {
		if item == target {
			return true
		}
	}
	return false
}

func stringValue(v any) string {
	switch value := v.(type) {
	case string:
		return value
	default:
		return ""
	}
}
