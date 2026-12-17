package service

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/controlplane"
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/cedar2025/xboard-node/internal/report"
	"github.com/cedar2025/xboard-node/internal/tracker"
)

type reportRecorder struct {
	fakeSink
	started chan struct{}
	packets []controlplane.ReportPayload
	block   bool
}

func (r *reportRecorder) Report(p controlplane.ReportPayload) error {
	r.packets = append(r.packets, p)
	if r.block && len(r.packets) == 1 {
		close(r.started)
		<-p.Context.Done()
		return p.Context.Err()
	}
	return r.reportErr
}

func serviceWithOutbox(dir string, r *reportRecorder) *Service {
	s := newTestService(&fakeKernel{running: true})
	s.cfg = &config.Config{Panel: config.PanelConfig{NodeID: 7, URL: "https://example.invalid"}, Kernel: config.KernelConfig{Type: "xray", ConfigDir: dir}}
	s.source = controlplane.NewLocalControlPlane(s.cfg)
	s.sink = r
	s.tracker = tracker.New()
	return s
}

func TestShutdownSerializesInflightAndTail(t *testing.T) {
	r := &reportRecorder{block: true, started: make(chan struct{})}
	s := serviceWithOutbox(t.TempDir(), r)
	s.tracker.ProcessWithUserConns(map[int][2]int64{3: {10, 20}}, map[int]map[string]bool{3: {"192.0.2.2": true}}, map[int]int{3: 1}, 1)
	s.pushReportAsync()
	select {
	case <-r.started:
	case <-time.After(2 * time.Second):
		t.Fatal("no async report")
	}
	s.tracker.Process(map[int][2]int64{3: {13, 25}}, nil, 0)
	s.stopKernel()
	s.pushReportSync()
	if len(r.packets) != 3 {
		t.Fatalf("expected in-flight, retry and tail, got %d", len(r.packets))
	}
	original, retry, tail := r.packets[0], r.packets[1], r.packets[2]
	if retry.ReportID != original.ReportID || retry.RecordAt != original.RecordAt || retry.Traffic[3] != [2]int64{10, 20} || tail.Traffic[3] != [2]int64{3, 5} || tail.ReportID == retry.ReportID {
		t.Fatal("report identity or byte conservation failed")
	}
	if retry.UserConns == nil || len(retry.UserConns) > 0 || len(retry.Alive) > 0 {
		t.Fatal("retry revived stale devices")
	}
	if entries, err := os.ReadDir(s.reportDir()); err != nil || len(entries) != 0 {
		t.Fatal("acknowledged packets not removed")
	}
}

func TestOutboxRestoresOnlyAccountingAndArchivesExpiredPackets(t *testing.T) {
	dir := t.TempDir()
	r := &reportRecorder{fakeSink: fakeSink{reportErr: errors.New("offline")}}
	s := serviceWithOutbox(dir, r)
	s.applyTrafficStatsSettings("diagnostic")
	s.kernel.(*fakeKernel).trafficStats = []report.TrafficStat{{SourceIP: "192.0.2.55", U: 1}}
	s.tracker.Process(map[int][2]int64{3: {12, 6}}, nil, 0)
	s.pushReportSync()
	first := r.packets[0]
	file := filepath.Join(s.reportDir(), first.ReportID+".json")
	data, err := os.ReadFile(file)
	if err != nil || strings.Contains(string(data), "192.0.2") || strings.Contains(string(data), "stats") {
		t.Fatal("outbox should only contain billing data")
	}
	info, err := os.Stat(file)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatal("wrong file permissions")
	}
	s.persistReport(billingPacket{"node-7-old", time.Now().Add(-8 * 24 * time.Hour).Unix(), map[int][2]int64{3: {9, 5}}})
	s.persistReport(billingPacket{"node-7-future", time.Now().Add(time.Hour).Unix(), map[int][2]int64{3: {5, 1}}})
	r = &reportRecorder{}
	restarted := serviceWithOutbox(dir, r)
	restarted.restoreReports()
	restarted.pushReportSync()
	if len(r.packets) != 1 || r.packets[0].ReportID != first.ReportID || r.packets[0].RecordAt != first.RecordAt || len(r.packets[0].TrafficStats) != 0 || r.packets[0].Traffic[3] != [2]int64{12, 6} {
		t.Fatal("wrong packet replayed")
	}
	if _, err := os.Stat(filepath.Join(restarted.reportDir(), "node-7-future.json.expired")); err != nil {
		t.Fatal("far-future packet must be quarantined")
	}
	if _, err := os.Stat(filepath.Join(restarted.reportDir(), "node-7-old.json.expired")); err != nil {
		t.Fatal("expired packet missing")
	}
}

func TestDisableDiagnosticsRedactsRetryAndExpiresConsent(t *testing.T) {
	r := &reportRecorder{fakeSink: fakeSink{reportErr: errors.New("offline")}}
	s := serviceWithOutbox(t.TempDir(), r)
	k := s.kernel.(*fakeKernel)
	s.applyTrafficStatsSettings("diagnostic")
	k.trafficStats = []report.TrafficStat{{SourceIP: "192.0.2.55", U: 1}}
	s.tracker.Process(map[int][2]int64{3: {1, 2}}, nil, 0)
	s.pushReportSync()
	s.handleWSEvent(context.Background(), controlplane.Event{Type: controlplane.EventSyncConfig, TrafficStatsMode: "privacy"})
	s.pushReportSync()
	if len(r.packets[0].TrafficStats) != 1 || len(r.packets[1].TrafficStats) != 0 || r.packets[1].ReportID != r.packets[0].ReportID || r.packets[1].Traffic[3] != [2]int64{1, 2} || k.trafficStatsEnabled {
		t.Fatal("diagnostic consent not applied")
	}
	s.applyTrafficStatsSettings("diagnostic")
	s.maintainLocalState(context.Background(), s.diagnosticUntil.Add(time.Second))
	if k.trafficStatsEnabled || s.trafficStatsMode != "off" {
		t.Fatal("stale diagnostic consent")
	}
}

func TestRotateOnlyUserAndMachineExplicitDelete(t *testing.T) {
	k := &fakeKernel{running: true}
	s := newTestService(k)
	s.lastConfig = &model.NodeSpec{Protocol: "vless"}
	s.updateUserState([]model.UserSpec{{ID: 1, UUID: "old", SpeedLimit: 8}})
	s.applyUserDelta(context.Background(), "add", []model.UserSpec{{ID: 1, UUID: "new", SpeedLimit: 10}})
	if k.updateCalls != 1 || k.removeCalls != 0 || k.addCalls != 0 || s.speedTracker.GetLimiter("old") != nil || s.speedTracker.GetLimiter("new") == nil {
		t.Fatal("identity not replaced in one update")
	}
	m := controlplane.NewNodeMailbox()
	s.machineMailbox = m
	s.markMailboxReadyAndDrain(context.Background())
	m.Apply(controlplane.Event{Type: controlplane.EventSyncUserDelta, DeltaAction: "remove", DeltaUsers: s.lastUsers})
	s.drainMachineMailbox(context.Background())
	if k.removeCalls != 1 || len(s.lastUsers) != 0 || s.speedTracker.GetLimiter("new") != nil {
		t.Fatal("last removal dropped")
	}
}

type certKernel struct {
	*fakeKernel
	reloads int
	fail    bool
}

func (k *certKernel) Reload(_ *model.NodeSpec, _ []model.UserSpec, tls kernel.TLSCert) error {
	k.reloads++
	if k.fail || !tls.HasCert() {
		return errors.New("reload unavailable")
	}
	return nil
}
func TestLocalCertificateReloadRetriesWithoutPolling(t *testing.T) {
	ctx := context.Background()
	base := &fakeKernel{running: true, startErr: errors.New("restart unavailable")}
	s := newTestService(base)
	k := &certKernel{fakeKernel: base, fail: true}
	s.kernel = k
	s.lastConfig = &model.NodeSpec{Protocol: "vless"}
	s.updateUserState([]model.UserSpec{{ID: 1, UUID: "user"}})
	s.appliedState.Config = s.lastConfig
	s.appliedState.Users = s.lastUsers
	if _, err := s.cert.Reconfigure(ctx, config.CertConfig{CertMode: "self", CertDir: t.TempDir(), Domain: "node.invalid"}); err != nil {
		t.Fatal(err)
	}
	s.maintainLocalState(ctx, time.Now())
	if s.appliedTLS.HasCert() {
		t.Fatal("failed reload committed")
	}
	k.fail = false
	s.maintainLocalState(ctx, time.Now().Add(30*time.Second))
	if k.reloads != 1 {
		t.Fatal("retried before the backoff expired")
	}
	s.maintainLocalState(ctx, s.certRetryAt)
	s.maintainLocalState(ctx, time.Now())
	if k.reloads != 2 || !s.appliedTLS.HasCert() {
		t.Fatal("cert not retried independently")
	}
}

type refreshSource struct {
	controlplane.Source
	resets atomic.Int32
}

func (s *refreshSource) SupportsPolling() bool { return true }
func (s *refreshSource) ResetETags()           { s.resets.Add(1) }
func (s *refreshSource) Poll(context.Context) (controlplane.Snapshot, error) {
	return controlplane.Snapshot{Users: []model.UserSpec{{ID: 1, UUID: "latest"}}}, nil
}
func TestPullTriggerBypassesCacheAndRejectsOutdatedPull(t *testing.T) {
	s := newTestService(&fakeKernel{running: true})
	cp := &refreshSource{}
	s.source = cp
	s.pullResults = make(chan pullResult, 1)
	s.handleWSEvent(context.Background(), controlplane.Event{Type: controlplane.EventPullUsers})
	s.handleWSEvent(context.Background(), controlplane.Event{Type: controlplane.EventSyncConfig, TrafficStatsMode: "off"})
	for i := 0; i < 2; i++ {
		select {
		case result := <-s.pullResults:
			if i == 0 {
				result.trafficStatsMode = "diagnostic"
			}
			s.applyPullResult(context.Background(), result)
		case <-time.After(2 * time.Second):
			t.Fatal("no forced poll")
		}
	}
	if cp.resets.Load() != 2 || s.trafficStatsMode != "off" || len(s.lastUsers) != 1 || s.lastUsers[0].UUID != "latest" {
		t.Fatal("stale poll overwrote newer event")
	}
}

func TestMailboxDeferredEmptyPreservesBaselineForDelta(t *testing.T) {
	k := &fakeKernel{running: true}
	s := newTestService(k)
	s.updateUserState([]model.UserSpec{{ID: 1, UUID: "old"}})
	m := controlplane.NewNodeMailbox()
	s.machineMailbox = m
	s.markMailboxReadyAndDrain(context.Background())
	m.Apply(controlplane.Event{Type: controlplane.EventSyncUsers, Users: []model.UserSpec{}})
	s.drainMachineMailbox(context.Background())
	m.Apply(controlplane.Event{Type: controlplane.EventSyncUserDelta, DeltaAction: "add", DeltaUsers: []model.UserSpec{{ID: 2, UUID: "new"}}})
	s.drainMachineMailbox(context.Background())
	if len(s.lastUsers) != 2 {
		t.Fatal("a transient empty sync discarded previously confirmed users")
	}
}
