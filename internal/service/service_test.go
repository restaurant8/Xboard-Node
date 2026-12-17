package service

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/cert"
	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/controlplane"
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/limiter"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/cedar2025/xboard-node/internal/report"
	"github.com/cedar2025/xboard-node/internal/tracker"
	"golang.org/x/time/rate"
)

type fakeKernel struct {
	running bool

	startErr  error
	updateErr error
	addErr    error

	startCalls  int
	updateCalls int
	addCalls    int
	removeCalls int

	onUpdateUsers func([]model.UserSpec)
	onAddUsers    func([]model.UserSpec)
	onRemoveUsers func([]model.UserSpec)

	speedLimitFunc  func(string) *rate.Limiter
	deviceLimitFunc func(string) (int, bool)

	trafficStats        []report.TrafficStat
	trafficStatsEnabled bool
}

func (f *fakeKernel) Name() string                      { return "fake" }
func (f *fakeKernel) Protocols() []string               { return []string{"vless"} }
func (f *fakeKernel) Capabilities() kernel.Capabilities { return kernel.Capabilities{} }
func (f *fakeKernel) Start(nodeConfig *model.NodeSpec, users []model.UserSpec, tls kernel.TLSCert) error {
	_, _, _ = nodeConfig, users, tls
	f.startCalls++
	if f.startErr != nil {
		return f.startErr
	}
	f.running = true
	return nil
}
func (f *fakeKernel) Stop()           { f.running = false }
func (f *fakeKernel) IsRunning() bool { return f.running }
func (f *fakeKernel) Reload(nodeConfig *model.NodeSpec, users []model.UserSpec, tls kernel.TLSCert) error {
	_, _, _ = nodeConfig, users, tls
	return nil
}
func (f *fakeKernel) AddUsers(users []model.UserSpec) (int, error) {
	f.addCalls++
	if f.onAddUsers != nil {
		f.onAddUsers(users)
	}
	if f.addErr != nil {
		return 0, f.addErr
	}
	return len(users), nil
}
func (f *fakeKernel) RemoveUsers(users []model.UserSpec) (int, error) {
	f.removeCalls++
	if f.onRemoveUsers != nil {
		f.onRemoveUsers(users)
	}
	return len(users), nil
}
func (f *fakeKernel) UpdateUsers(users []model.UserSpec) (int, int, error) {
	f.updateCalls++
	if f.onUpdateUsers != nil {
		f.onUpdateUsers(users)
	}
	if f.updateErr != nil {
		return 0, 0, f.updateErr
	}
	return len(users), 0, nil
}
func (f *fakeKernel) GetUserTraffic(ctx context.Context) (map[int][2]int64, map[int]map[string]bool, map[int]int, int, error) {
	_ = ctx
	return nil, nil, nil, 0, nil
}
func (f *fakeKernel) FlushTrafficStats() []report.TrafficStat {
	stats := f.trafficStats
	f.trafficStats = nil
	return stats
}
func (f *fakeKernel) CloseConnection(ctx context.Context, connID string) error {
	_, _ = ctx, connID
	return nil
}
func (f *fakeKernel) CloseUserConnections(ctx context.Context, uuid string) error {
	_, _ = ctx, uuid
	return nil
}
func (f *fakeKernel) SetSpeedLimitFunc(fn func(uuid string) *rate.Limiter) { f.speedLimitFunc = fn }
func (f *fakeKernel) SetDeviceLimitFunc(fn func(uuid string) (int, bool))  { f.deviceLimitFunc = fn }
func (f *fakeKernel) SetTrafficStatsEnabled(enabled bool)                  { f.trafficStatsEnabled = enabled }
func (f *fakeKernel) UpdateGlobalDevices(users map[int][]string)           { _ = users }
func (f *fakeKernel) ClearGlobalDevices()                                  {}

func newTestService(k *fakeKernel) *Service {
	sharedLimiter := limiter.New()
	s := &Service{
		kernel:       k,
		limiter:      sharedLimiter,
		speedTracker: limiter.NewSpeedTracker(sharedLimiter),
		cert:         cert.NewManager(config.CertConfig{}),
	}
	k.SetSpeedLimitFunc(s.speedTracker.GetLimiter)
	k.SetDeviceLimitFunc(s.limiter.GetDeviceLimitByUUID)
	return s
}

func TestTrafficReportRetryKeepsSameReportIDAndDoesNotMergeFreshTraffic(t *testing.T) {
	s := newTestService(&fakeKernel{})
	s.cfg = &config.Config{Panel: config.PanelConfig{NodeID: 7}}
	s.tracker = tracker.New()

	s.tracker.Process(map[int][2]int64{1: {100, 200}}, nil, 1)
	traffic, reportID, retrying := s.takeTrafficReport()
	if retrying {
		t.Fatal("first report should not be marked as retry")
	}
	if reportID == "" {
		t.Fatal("expected report id for non-empty traffic")
	}
	if traffic[1] != [2]int64{100, 200} {
		t.Fatalf("first traffic = %v", traffic[1])
	}

	s.rememberFailedTraffic(reportID, traffic, nil, retrying)
	s.tracker.Process(map[int][2]int64{1: {150, 260}, 2: {30, 40}}, nil, 2)

	retryTraffic, retryReportID, retrying := s.takeTrafficReport()
	if !retrying {
		t.Fatal("expected retry report")
	}
	if retryReportID != reportID {
		t.Fatalf("retry report id = %q, want %q", retryReportID, reportID)
	}
	if len(retryTraffic) != 1 || retryTraffic[1] != [2]int64{100, 200} {
		t.Fatalf("retry traffic = %#v, want original packet only", retryTraffic)
	}

	s.clearRetryTraffic(retryReportID, retrying)
	freshTraffic, freshReportID, retrying := s.takeTrafficReport()
	if retrying {
		t.Fatal("fresh report should not be marked as retry after clearing")
	}
	if freshReportID == "" || freshReportID == reportID {
		t.Fatalf("fresh report id = %q, old %q", freshReportID, reportID)
	}
	if freshTraffic[1] != [2]int64{50, 60} || freshTraffic[2] != [2]int64{30, 40} {
		t.Fatalf("fresh traffic = %#v, want pending deltas only", freshTraffic)
	}
}

func TestBuildTrafficStatsUsesPrivacyAggregate(t *testing.T) {
	s := newTestService(&fakeKernel{})
	s.trafficStatsMode = "privacy"
	recordAt := time.Unix(1780560000, 0)

	stats := s.buildTrafficStats(map[int][2]int64{
		1: {100, 200},
		2: {30, 40},
	}, nil, recordAt)
	if len(stats) != 1 {
		t.Fatalf("stats len = %d, want 1", len(stats))
	}

	stat := stats[0]
	if stat.Category != "total" {
		t.Fatalf("category = %q, want total", stat.Category)
	}
	if stat.MainDomain != nil {
		t.Fatalf("main_domain = %q, want omitted in privacy mode", *stat.MainDomain)
	}
	if stat.U != 130 || stat.D != 240 {
		t.Fatalf("traffic = %d/%d, want 130/240", stat.U, stat.D)
	}
	if stat.RecordAt != recordAt.Unix() {
		t.Fatalf("record_at = %d, want %d", stat.RecordAt, recordAt.Unix())
	}
}

func TestBuildTrafficStatsDiagnosticCarriesDomainField(t *testing.T) {
	s := newTestService(&fakeKernel{})
	s.trafficStatsMode = "diagnostic"

	stats := s.buildTrafficStats(map[int][2]int64{1: {0, 55}}, nil, time.Unix(1780560000, 0))
	if len(stats) != 1 {
		t.Fatalf("stats len = %d, want 1", len(stats))
	}
	if stats[0].MainDomain == nil {
		t.Fatal("main_domain should be present in diagnostic mode")
	}
	if *stats[0].MainDomain != "" {
		t.Fatalf("main_domain = %q, want empty until kernel exposes domain counters", *stats[0].MainDomain)
	}
	if stats[0].U != 0 || stats[0].D != 55 {
		t.Fatalf("traffic = %d/%d, want 0/55", stats[0].U, stats[0].D)
	}
}

func TestBuildTrafficStatsDisabled(t *testing.T) {
	s := newTestService(&fakeKernel{})
	s.trafficStatsMode = "off"

	if stats := s.buildTrafficStats(map[int][2]int64{1: {100, 200}}, nil, time.Unix(1780560000, 0)); stats != nil {
		t.Fatalf("stats = %#v, want nil when disabled", stats)
	}
}

func TestBuildTrafficStatsDiagnosticUsesDetailedStats(t *testing.T) {
	s := newTestService(&fakeKernel{})
	s.trafficStatsMode = "diagnostic"
	mainDomain := "example.com"
	recordAt := time.Unix(1780560000, 0)

	stats := s.buildTrafficStats(map[int][2]int64{1: {1000, 2000}}, []report.TrafficStat{{
		UserID:          1,
		SourceIP:        "203.0.113.10",
		DestinationIP:   "93.184.216.34",
		Destination:     "example.com",
		DestinationPort: 443,
		Network:         "tcp",
		Category:        "domain",
		MainDomain:      &mainDomain,
		U:               120,
		D:               340,
	}}, recordAt)

	if len(stats) != 1 {
		t.Fatalf("stats len = %d, want 1", len(stats))
	}
	if stats[0].UserID != 1 || stats[0].SourceIP != "203.0.113.10" || stats[0].Destination != "example.com" {
		t.Fatalf("unexpected detailed stat: %#v", stats[0])
	}
	if stats[0].U != 120 || stats[0].D != 340 {
		t.Fatalf("traffic = %d/%d, want detailed 120/340", stats[0].U, stats[0].D)
	}
	if stats[0].RecordAt != recordAt.Unix() {
		t.Fatalf("record_at = %d, want %d", stats[0].RecordAt, recordAt.Unix())
	}
}

func TestTrafficStatsRetryKeepsOriginalPayload(t *testing.T) {
	k := &fakeKernel{}
	s := newTestService(k)
	s.trafficStatsMode = "diagnostic"
	mainDomain := "example.com"
	recordAt := time.Unix(1780560000, 0)

	stats := s.buildTrafficStats(map[int][2]int64{1: {100, 200}}, []report.TrafficStat{{
		UserID:     1,
		Category:   "domain",
		MainDomain: &mainDomain,
		U:          100,
		D:          200,
	}}, recordAt)
	s.rememberFailedTraffic("rid-1", map[int][2]int64{1: {100, 200}}, stats, false)

	s.trafficStatsMode = "off"
	retryStats := s.takeTrafficStats(true, map[int][2]int64{1: {100, 200}}, time.Unix(1780560600, 0))
	if len(retryStats) != 1 {
		t.Fatalf("retry stats len = %d, want 1", len(retryStats))
	}
	if retryStats[0].RecordAt != recordAt.Unix() || retryStats[0].MainDomain == nil || *retryStats[0].MainDomain != "example.com" {
		t.Fatalf("retry stats changed: %#v", retryStats[0])
	}
}

func TestApplyUserUpdateIgnoresTransientEmptySync(t *testing.T) {
	k := &fakeKernel{running: true}
	s := newTestService(k)
	s.lastConfig = &model.NodeSpec{Protocol: "vless"}
	users := []model.UserSpec{
		{ID: 1, UUID: "uuid-1"},
		{ID: 2, UUID: "uuid-2"},
		{ID: 3, UUID: "uuid-3"},
	}
	s.updateUserState(users)

	wipedLen := -1
	k.onUpdateUsers = func(u []model.UserSpec) { wipedLen = len(u) }

	// Panel/DB/cache hiccups and returns an empty user list at runtime.
	empty := []model.UserSpec{}
	s.applyUserUpdate(context.Background(), empty, computeUserHash(empty))

	// The kernel inbound must NOT be wiped on a single empty response, and the
	// in-memory snapshot must be preserved (otherwise every user gets rejected
	// with "invalid request user id" until the node is restarted).
	if k.updateCalls != 0 {
		t.Fatalf("kernel UpdateUsers called %d times on empty sync (wiped %d users); want 0", k.updateCalls, wipedLen)
	}
	if len(s.lastUsers) != 3 {
		t.Fatalf("lastUsers = %d after empty sync, want 3 preserved", len(s.lastUsers))
	}
}

func TestApplyUserUpdateAcceptsEmptyAfterThreshold(t *testing.T) {
	k := &fakeKernel{running: true}
	s := newTestService(k)
	s.lastConfig = &model.NodeSpec{Protocol: "vless"}
	s.updateUserState([]model.UserSpec{{ID: 1, UUID: "u1"}})

	empty := []model.UserSpec{}
	h := computeUserHash(empty)
	for i := 0; i < emptyUserSyncThreshold; i++ {
		s.applyUserUpdate(context.Background(), empty, h)
	}

	// A genuine "all users removed" must still converge once we have seen
	// emptyUserSyncThreshold consecutive empty responses.
	if len(s.lastUsers) != 0 {
		t.Fatalf("lastUsers = %d after %d empty syncs, want 0 (genuine removal must converge)", len(s.lastUsers), emptyUserSyncThreshold)
	}
	if k.updateCalls != 1 {
		t.Fatalf("kernel UpdateUsers called %d times, want exactly 1 (only the confirmed wipe)", k.updateCalls)
	}
}

func TestApplyUserUpdateNonEmptyResetsEmptyStreak(t *testing.T) {
	k := &fakeKernel{running: true}
	s := newTestService(k)
	s.lastConfig = &model.NodeSpec{Protocol: "vless"}
	full := []model.UserSpec{{ID: 1, UUID: "u1"}, {ID: 2, UUID: "u2"}}
	s.updateUserState(full)

	empty := []model.UserSpec{}
	// Two transient empties (below threshold) — must be ignored.
	s.applyUserUpdate(context.Background(), empty, computeUserHash(empty))
	s.applyUserUpdate(context.Background(), empty, computeUserHash(empty))
	// Panel recovers with the real list — streak must reset.
	recovered := []model.UserSpec{{ID: 1, UUID: "u1"}, {ID: 2, UUID: "u2"}, {ID: 3, UUID: "u3"}}
	s.applyUserUpdate(context.Background(), recovered, computeUserHash(recovered))
	if len(s.lastUsers) != 3 {
		t.Fatalf("lastUsers = %d after recovery, want 3", len(s.lastUsers))
	}
	if s.emptyUserSyncStreak != 0 {
		t.Fatalf("emptyUserSyncStreak = %d after non-empty sync, want 0", s.emptyUserSyncStreak)
	}
	// A single fresh empty after recovery must again be ignored, not wiped.
	s.applyUserUpdate(context.Background(), empty, computeUserHash(empty))
	if len(s.lastUsers) != 3 {
		t.Fatalf("lastUsers = %d after post-recovery empty, want 3 preserved", len(s.lastUsers))
	}
}

func TestApplyUserUpdatePreparesLimiterBeforeKernelUpdate(t *testing.T) {
	k := &fakeKernel{running: true}
	s := newTestService(k)
	s.lastConfig = &model.NodeSpec{Protocol: "vless"}
	oldUsers := []model.UserSpec{{ID: 1, UUID: "uuid-old", SpeedLimit: 4}}
	s.updateUserState(oldUsers)

	newUsers := []model.UserSpec{{ID: 2, UUID: "uuid-new", SpeedLimit: 8}}
	k.onUpdateUsers = func(users []model.UserSpec) {
		if len(users) != 1 || users[0].UUID != "uuid-new" {
			t.Fatalf("unexpected users passed to UpdateUsers: %#v", users)
		}
		if got := k.speedLimitFunc("uuid-new"); got == nil {
			t.Fatal("expected new user's limiter to be visible before kernel UpdateUsers")
		}
	}

	s.applyUserUpdate(context.Background(), newUsers, computeUserHash(newUsers))

	if got := k.updateCalls; got != 1 {
		t.Fatalf("UpdateUsers call count = %d, want 1", got)
	}
	if len(s.lastUsers) != 1 || s.lastUsers[0].UUID != "uuid-new" {
		t.Fatalf("lastUsers = %#v, want new users", s.lastUsers)
	}
	if s.speedTracker.GetLimiter("uuid-new") == nil {
		t.Fatal("expected limiter for new user after successful update")
	}
}

func TestApplyUserUpdateRestoresStateWhenKernelAndRestartFail(t *testing.T) {
	k := &fakeKernel{
		running:   true,
		updateErr: errors.New("update failed"),
		startErr:  errors.New("restart failed"),
	}
	s := newTestService(k)
	s.lastConfig = &model.NodeSpec{Protocol: "vless"}
	oldUsers := []model.UserSpec{{ID: 1, UUID: "uuid-old", SpeedLimit: 4}}
	s.updateUserState(oldUsers)
	oldHash := s.lastUserHash

	newUsers := []model.UserSpec{{ID: 2, UUID: "uuid-new", SpeedLimit: 8}}
	s.applyUserUpdate(context.Background(), newUsers, computeUserHash(newUsers))

	if got := k.startCalls; got != 1 {
		t.Fatalf("Start call count = %d, want 1", got)
	}
	if len(s.lastUsers) != 1 || s.lastUsers[0].UUID != "uuid-old" {
		t.Fatalf("lastUsers = %#v, want restored old users", s.lastUsers)
	}
	if s.lastUserHash != oldHash {
		t.Fatalf("lastUserHash = %q, want %q", s.lastUserHash, oldHash)
	}
	if s.speedTracker.GetLimiter("uuid-old") == nil {
		t.Fatal("expected old limiter to be restored after rollback")
	}
	if s.speedTracker.GetLimiter("uuid-new") != nil {
		t.Fatal("expected new limiter to be removed after rollback")
	}
}

func TestApplyPullResultConfigChangeDoesNotWipeUsersOnTransientEmpty(t *testing.T) {
	k := &fakeKernel{running: true}
	s := newTestService(k)
	s.cfg = &config.Config{}
	s.lastConfig = &model.NodeSpec{Protocol: "vless"}
	s.lastConfigHash = "old-config-hash"
	users := []model.UserSpec{
		{ID: 1, UUID: "u1"}, {ID: 2, UUID: "u2"}, {ID: 3, UUID: "u3"},
	}
	s.updateUserState(users)

	// A poll carrying a config change AND a (transiently) empty user list — e.g.
	// a cert renewal coinciding with a panel/DB hiccup. The empty list must not
	// bypass the empty-sync protection: users are kept and the kernel stays up.
	empty := []model.UserSpec{}
	result := pullResult{
		config:     &model.NodeSpec{Protocol: "vless", ServerPort: 443},
		configHash: "new-config-hash",
		users:      empty,
		userHash:   computeUserHash(empty),
	}
	s.applyPullResult(context.Background(), result)

	if !k.running {
		t.Fatal("kernel must stay running through a transient empty user sync on config change")
	}
	if len(s.lastUsers) != 3 {
		t.Fatalf("lastUsers = %d after transient empty on config change, want 3 preserved", len(s.lastUsers))
	}
}

func TestApplyUserUpdateStartsKernelWhenNotRunning(t *testing.T) {
	// Node started with zero users: kernel is not running yet. When the first
	// user arrives it must start the kernel with the NEW user set rather than
	// dropping the update (previously ensureRunning() saw the empty snapshot and
	// silently discarded it, leaving the node stuck until restart).
	k := &fakeKernel{running: false}
	s := newTestService(k)
	s.lastConfig = &model.NodeSpec{Protocol: "vless"}
	s.updateUserState([]model.UserSpec{}) // zero-user start

	newUsers := []model.UserSpec{{ID: 1, UUID: "uuid-1", SpeedLimit: 5}}
	s.applyUserUpdate(context.Background(), newUsers, computeUserHash(newUsers))

	if !k.running {
		t.Fatal("kernel should be running after first user arrives")
	}
	if k.startCalls != 1 {
		t.Fatalf("Start call count = %d, want 1", k.startCalls)
	}
	if len(s.lastUsers) != 1 || s.lastUsers[0].UUID != "uuid-1" {
		t.Fatalf("lastUsers = %#v, want the new user", s.lastUsers)
	}
	if s.lastUserHash != computeUserHash(newUsers) {
		t.Fatalf("lastUserHash not updated after starting kernel")
	}
	if s.speedTracker.GetLimiter("uuid-1") == nil {
		t.Fatal("expected limiter for the new user after kernel start")
	}
}

func TestApplyUserDeltaAddStartsKernelWhenNotRunning(t *testing.T) {
	// Same zero-user-start scenario but the first user arrives via a delta.
	k := &fakeKernel{running: false}
	s := newTestService(k)
	s.lastConfig = &model.NodeSpec{Protocol: "vless"}
	s.updateUserState([]model.UserSpec{})

	delta := []model.UserSpec{{ID: 7, UUID: "uuid-7"}}
	s.applyUserDelta(context.Background(), "add", delta)

	if !k.running {
		t.Fatal("kernel should be running after first delta-add user")
	}
	if k.startCalls != 1 {
		t.Fatalf("Start call count = %d, want 1", k.startCalls)
	}
	if k.addCalls != 0 {
		t.Fatalf("AddUsers should not be called when starting fresh, got %d", k.addCalls)
	}
	if len(s.lastUsers) != 1 || s.lastUsers[0].UUID != "uuid-7" {
		t.Fatalf("lastUsers = %#v, want the delta user", s.lastUsers)
	}
}

func TestApplyUserDeltaAddPreparesLimiterBeforeKernelUpdate(t *testing.T) {
	k := &fakeKernel{running: true}
	s := newTestService(k)
	s.lastConfig = &model.NodeSpec{Protocol: "vless"}
	oldUsers := []model.UserSpec{{ID: 1, UUID: "uuid-old", SpeedLimit: 4}}
	s.updateUserState(oldUsers)

	delta := []model.UserSpec{{ID: 2, UUID: "uuid-new", SpeedLimit: 8}}
	k.onAddUsers = func(users []model.UserSpec) {
		if len(users) != 1 || users[0].UUID != "uuid-new" {
			t.Fatalf("unexpected users passed to AddUsers: %#v", users)
		}
		if got := k.speedLimitFunc("uuid-new"); got == nil {
			t.Fatal("expected delta user's limiter to be visible before kernel AddUsers")
		}
	}

	s.applyUserDelta(context.Background(), "add", delta)

	if got := k.addCalls; got != 1 {
		t.Fatalf("AddUsers call count = %d, want 1", got)
	}
	if s.speedTracker.GetLimiter("uuid-new") == nil {
		t.Fatal("expected limiter for delta-added user after successful update")
	}
}

func TestValidateNodeRuntimeRejectsUnsupportedDNSProvider(t *testing.T) {
	cfg := &config.Config{Kernel: config.KernelConfig{Type: "singbox"}}
	err := validateNodeRuntime(cfg, []string{"http"}, &model.NodeSpec{
		Protocol: "http",
		CertConfig: &config.CertConfig{
			CertMode:    "dns",
			DNSProvider: "3123123",
			Domain:      "example.com",
		},
	}, kernel.TLSCert{CertPEM: []byte("CERT"), KeyPEM: []byte("KEY")})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if err.Error() == "" {
		t.Fatal("expected non-empty error")
	}
	if got := err.Error(); !strings.HasPrefix(got, `unsupported cert_config.dns_provider "3123123" (supported: `) {
		t.Fatalf("unexpected error: %v", got)
	}
}

func TestValidateNodeRuntimeAllowsSelfManagedTLSBeforeFilesExist(t *testing.T) {
	cfg := &config.Config{Kernel: config.KernelConfig{Type: "singbox"}}
	err := validateNodeRuntime(cfg, []string{"anytls", "hysteria"}, &model.NodeSpec{
		Protocol: "anytls",
		CertConfig: &config.CertConfig{
			CertMode: "self",
			Domain:   "example.com",
		},
	}, kernel.TLSCert{})
	if err != nil {
		t.Fatalf("expected self-managed TLS config to pass validation, got %v", err)
	}
}

func TestValidateNodeRuntimeAllowsSingboxRealityWithRequiredFields(t *testing.T) {
	cfg := &config.Config{Kernel: config.KernelConfig{Type: "singbox"}}
	err := validateNodeRuntime(cfg, []string{"vless"}, &model.NodeSpec{
		Protocol: "vless",
		TLS:      2,
		TLSSettings: map[string]any{
			"private_key": "test-key",
			"server_name": "example.com",
		},
	}, kernel.TLSCert{CertPEM: []byte("CERT"), KeyPEM: []byte("KEY")})
	if err != nil {
		t.Fatalf("expected sing-box reality validation to pass, got %v", err)
	}
}

func TestValidateNodeRuntimeRejectsRealityWithoutTLSSettings(t *testing.T) {
	cfg := &config.Config{Kernel: config.KernelConfig{Type: "singbox"}}
	err := validateNodeRuntime(cfg, []string{"vless"}, &model.NodeSpec{
		Protocol: "vless",
		TLS:      2,
	}, kernel.TLSCert{CertPEM: []byte("CERT"), KeyPEM: []byte("KEY")})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if got := err.Error(); got != "reality tls requires tls_settings" {
		t.Fatalf("unexpected error: %v", got)
	}
}

func TestValidateNodeRuntimeRejectsRealityWithoutPrivateKey(t *testing.T) {
	cfg := &config.Config{Kernel: config.KernelConfig{Type: "singbox"}}
	err := validateNodeRuntime(cfg, []string{"vless"}, &model.NodeSpec{
		Protocol: "vless",
		TLS:      2,
		TLSSettings: map[string]any{
			"server_name": "example.com",
		},
	}, kernel.TLSCert{CertPEM: []byte("CERT"), KeyPEM: []byte("KEY")})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if got := err.Error(); got != "reality tls requires tls_settings.private_key" {
		t.Fatalf("unexpected error: %v", got)
	}
}

func TestValidateNodeRuntimeRejectsRealityWithoutServerNameOrDest(t *testing.T) {
	cfg := &config.Config{Kernel: config.KernelConfig{Type: "singbox"}}
	err := validateNodeRuntime(cfg, []string{"vless"}, &model.NodeSpec{
		Protocol: "vless",
		TLS:      2,
		TLSSettings: map[string]any{
			"private_key": "test-key",
		},
	}, kernel.TLSCert{CertPEM: []byte("CERT"), KeyPEM: []byte("KEY")})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if got := err.Error(); got != "reality tls requires tls_settings.server_name or tls_settings.dest" {
		t.Fatalf("unexpected error: %v", got)
	}
}

type fakePushClient struct {
	connected bool
}

func (f *fakePushClient) Run(context.Context) {}
func (f *fakePushClient) IsConnected() bool   { return f.connected }
func (f *fakePushClient) SendDeviceReport(map[int][]string, map[int]int, string) bool {
	return f.connected
}

type recordedDeviceReport struct {
	devices   map[int][]string
	userConns map[int]int
	version   string
}

type fakeSink struct {
	reportErr        error
	reportDevicesOK  bool
	reportCalls      int
	deviceReports    []recordedDeviceReport
}

func (f *fakeSink) Report(controlplane.ReportPayload) error {
	f.reportCalls++
	return f.reportErr
}
func (f *fakeSink) ReportDevices(_ controlplane.PushClient, devices map[int][]string, userConns map[int]int, snapshotVersion string) bool {
	if !f.reportDevicesOK {
		return false
	}
	f.deviceReports = append(f.deviceReports, recordedDeviceReport{
		devices:   devices,
		userConns: userConns,
		version:   snapshotVersion,
	})
	return true
}
func (f *fakeSink) SupportsReporting() bool     { return true }
func (f *fakeSink) SupportsDeviceReports() bool { return true }

func TestHandleWSStatusReconnectMarksAliveDirtyAndPushesSnapshot(t *testing.T) {
	k := &fakeKernel{running: true}
	s := newTestService(k)
	s.tracker = tracker.New()
	s.wsClient = &fakePushClient{connected: true}
	sink := &fakeSink{reportDevicesOK: true}
	s.sink = sink

	// Populate tracker and flush once so the snapshot is clean (unchanged).
	s.tracker.ProcessWithUserConns(
		nil,
		map[int]map[string]bool{1: {"198.51.100.1": true}},
		map[int]int{1: 4},
		4,
	)
	if initial := s.tracker.FlushConnectionSnapshot(); initial.Alive == nil {
		t.Fatal("expected initial snapshot flush")
	}
	if unchanged := s.tracker.FlushConnectionSnapshot(); unchanged.Alive != nil {
		t.Fatal("expected clean tracker before WS reconnect")
	}

	// Simulate WS reconnect: must mark snapshot dirty and push immediately.
	s.handleWSStatus(context.Background(), controlplane.StatusChange{Connected: true})

	if len(sink.deviceReports) != 1 {
		t.Fatalf("deviceReports after reconnect = %d, want 1", len(sink.deviceReports))
	}
	got := sink.deviceReports[0]
	if len(got.devices[1]) != 1 || got.devices[1][0] != "198.51.100.1" {
		t.Fatalf("unexpected devices on reconnect: %#v", got.devices)
	}
	if got.userConns[1] != 4 {
		t.Fatalf("userConns[1] = %d, want 4", got.userConns[1])
	}
	if got.version == "" {
		t.Fatal("expected non-empty snapshot version on reconnect")
	}

	// If reconnect push fails (e.g. write queue full), tracker must stay dirty for retry.
	sink.reportDevicesOK = false
	s.handleWSStatus(context.Background(), controlplane.StatusChange{Connected: true})
	sink.reportDevicesOK = true
	s.sendDeviceBatch()
	if len(sink.deviceReports) != 2 {
		t.Fatalf("expected retry push after failed reconnect send, got %d reports", len(sink.deviceReports))
	}
}

func TestStopKernelAndTrackAndEnforceClearTrackedConnections(t *testing.T) {
	k := &fakeKernel{running: true}
	s := newTestService(k)
	s.tracker = tracker.New()

	s.tracker.ProcessWithUserConns(
		nil,
		map[int]map[string]bool{9: {"203.0.113.9": true}},
		map[int]int{9: 2},
		2,
	)
	beforeStop := s.tracker.CurrentConnectionSnapshot()
	if len(beforeStop.Alive) != 1 || beforeStop.UserConns[9] != 2 {
		t.Fatalf("unexpected pre-stop snapshot: %+v", beforeStop)
	}

	// stopKernel stops the kernel and immediately publishes an empty drain snapshot.
	s.stopKernel()
	if k.IsRunning() {
		t.Fatal("expected kernel to be stopped")
	}
	afterStop := s.tracker.CurrentConnectionSnapshot()
	if len(afterStop.Alive) != 0 || afterStop.UserConns == nil || len(afterStop.UserConns) != 0 {
		t.Fatalf("expected empty drain snapshot after stopKernel, got %+v", afterStop)
	}
	if afterStop.Version == beforeStop.Version {
		t.Fatal("expected stopKernel drain to advance snapshot version")
	}
	if s.tracker.ActiveConnections() != 0 {
		t.Fatalf("ActiveConnections = %d, want 0", s.tracker.ActiveConnections())
	}

	// Also verify trackAndEnforce clears ghost online devices if kernel stopped externally.
	s.tracker.ProcessWithUserConns(
		nil,
		map[int]map[string]bool{10: {"203.0.113.10": true}},
		map[int]int{10: 3},
		3,
	)
	s.trackAndEnforce(context.Background())
	cleared := s.tracker.CurrentConnectionSnapshot()
	if len(cleared.Alive) != 0 || cleared.UserConns == nil || len(cleared.UserConns) != 0 {
		t.Fatalf("expected trackAndEnforce to clear stopped kernel state, got %+v", cleared)
	}

	// Subsequent ticks while already empty must not emit redundant versions.
	vCleared := cleared.Version
	s.trackAndEnforce(context.Background())
	if again := s.tracker.CurrentConnectionSnapshot(); again.Version != vCleared {
		t.Fatalf("redundant empty sample published while kernel remained stopped: %s -> %s", vCleared, again.Version)
	}
}

func TestPushReportSyncFailureDoesNotAccumulateAliveIPsBuf(t *testing.T) {
	k := &fakeKernel{running: true}
	s := newTestService(k)
	s.cfg = &config.Config{Panel: config.PanelConfig{NodeID: 3}, Kernel: config.KernelConfig{Type: "xray"}}
	s.tracker = tracker.New()
	s.source = controlplane.NewLocalControlPlane(s.cfg)
	s.sink = &fakeSink{reportErr: errors.New("panel down")}

	s.tracker.ProcessWithUserConns(nil, map[int]map[string]bool{1: {"1.1.1.1": true}}, map[int]int{1: 1}, 1)
	s.pushReportSync()

	// Advance to empty state; failed HTTP report must not have restored old IPs into aliveIPsBuf.
	s.tracker.ProcessWithUserConns(nil, map[int]map[string]bool{}, map[int]int{}, 0)
	s.pushReportSync()

	flushed := s.tracker.FlushAliveIPs()
	if flushed != nil && len(flushed) != 0 {
		t.Fatalf("failed HTTP reports leaked old alive IPs: %#v", flushed)
	}
}
