package controlplane

import (
	"context"
	"fmt"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/cedar2025/xboard-node/internal/panel"
)

// MachinePanelControlPlane implements ControlPlane for a single node running
// under the machine orchestrator. REST calls go through a per-node panel.Client
// with machine-level auth; WS events are delivered via an externally-managed
// PushClient supplied by the machine WS mux.
type MachinePanelControlPlane struct {
	client *panel.Client
	kcfg   config.KernelConfig
	push   PushClient // virtual push client from WS mux (may be nil)

	registerFn func(statuses chan<- StatusChange) *NodeMailbox
}

// NewMachinePanelControlPlane creates a per-node control plane for machine mode.
// push may be nil if WS is unavailable.
// registerFn is called during Initial() to wire machine mailbox access and status
// updates into the service loop. It may be nil when WS is not used.
func NewMachinePanelControlPlane(
	client *panel.Client,
	kcfg config.KernelConfig,
	push PushClient,
	registerFn func(statuses chan<- StatusChange) *NodeMailbox,
) *MachinePanelControlPlane {
	return &MachinePanelControlPlane{
		client:     client,
		kcfg:       kcfg,
		push:       push,
		registerFn: registerFn,
	}
}

func (p *MachinePanelControlPlane) SupportsPolling() bool       { return true }
func (p *MachinePanelControlPlane) SupportsDiscovery() bool     { return false }
func (p *MachinePanelControlPlane) SupportsReporting() bool     { return true }
func (p *MachinePanelControlPlane) SupportsDeviceReports() bool { return p.push != nil }

func (p *MachinePanelControlPlane) Initial(
	ctx context.Context,
	metricsFn func() map[string]interface{},
	events chan<- Event,
	statuses chan<- StatusChange,
) (Bootstrap, error) {
	// In machine mode the orchestrator handles the shared WS handshake, but each
	// node service still needs one initial REST snapshot so newly discovered nodes
	// can start immediately instead of waiting for a subsequent WS full-sync.
	hs, err := p.client.HandshakeContext(ctx, true)
	if err != nil {
		return Bootstrap{}, fmt.Errorf("machine node handshake: %w", err)
	}

	bootstrap := Bootstrap{}
	if hs != nil {
		bootstrap.SnapshotEpoch = hs.SnapshotEpoch
		bootstrap.PushInterval = hs.Settings.PushInterval
		bootstrap.PullInterval = hs.Settings.PullInterval
		bootstrap.TrafficStatsMode = hs.Settings.TrafficStatsMode
		bootstrap.TrafficStatsInterval = hs.Settings.TrafficStatsInterval
	}

	configSnapshot, err := p.client.GetConfigContext(ctx)
	if err != nil {
		return Bootstrap{}, fmt.Errorf("machine initial config: %w", err)
	}
	if configSnapshot == nil {
		return Bootstrap{}, fmt.Errorf("machine initial config is nil")
	}
	users, err := p.client.GetUsersContext(ctx)
	if err != nil {
		return Bootstrap{}, fmt.Errorf("machine initial users: %w", err)
	}
	bootstrap.Config, err = model.NodeSpecFromPanelValidated(configSnapshot, p.kcfg)
	if err != nil {
		return Bootstrap{}, fmt.Errorf("machine initial config normalize: %w", err)
	}
	bootstrap.Users = model.UserSpecsFromPanel(users)
	if configSnapshot.BaseConfig.TrafficStatsMode != "" {
		bootstrap.TrafficStatsMode = configSnapshot.BaseConfig.TrafficStatsMode
		bootstrap.TrafficStatsInterval = configSnapshot.BaseConfig.TrafficStatsInterval
	}

	// Register mailbox access after the initial snapshot is prepared, so the
	// Service can start the kernel immediately and only then drain coalesced WS
	// state from the machine mailbox.
	if p.push != nil {
		if p.registerFn != nil {
			bootstrap.Mailbox = p.registerFn(statuses)
		}
		bootstrap.Push = p.push
	}

	return bootstrap, nil
}

func (p *MachinePanelControlPlane) ResetETags() { p.client.ResetETags() }

func (p *MachinePanelControlPlane) Poll(ctx context.Context) (result Snapshot, err error) {
	defer func() {
		if err != nil {
			p.ResetETags()
		}
	}()
	configSnapshot, err := p.client.GetConfigContext(ctx)
	if err != nil {
		return Snapshot{}, fmt.Errorf("machine poll config: %w", err)
	}
	users, err := p.client.GetUsersContext(ctx)
	if err != nil {
		return Snapshot{}, fmt.Errorf("machine poll users: %w", err)
	}
	select {
	case <-ctx.Done():
		return Snapshot{}, ctx.Err()
	default:
	}
	snapshot := Snapshot{}
	if configSnapshot != nil {
		nodeSpec, err := model.NodeSpecFromPanelValidated(configSnapshot, p.kcfg)
		if err != nil {
			return Snapshot{}, fmt.Errorf("machine poll normalize: %w", err)
		}
		snapshot.Config = nodeSpec
		snapshot.TrafficStatsMode = configSnapshot.BaseConfig.TrafficStatsMode
		snapshot.TrafficStatsInterval = configSnapshot.BaseConfig.TrafficStatsInterval
	}
	if users != nil {
		snapshot.Users = model.UserSpecsFromPanel(users)
	}
	return snapshot, nil
}

func (p *MachinePanelControlPlane) Discover(
	ctx context.Context,
	metricsFn func() map[string]interface{},
	events chan<- Event,
	statuses chan<- StatusChange,
) (PushClient, error) {
	return nil, nil
}

func (p *MachinePanelControlPlane) Report(payload ReportPayload) error {
	ctx := payload.Context
	if ctx == nil {
		ctx = context.Background()
	}
	return p.client.ReportAt(ctx, payload.RecordAt,
		payload.ReportID, payload.Traffic, payload.TrafficStats, payload.Alive, payload.Online, payload.UserConns,
		payload.CPU, payload.Mem, payload.Swap, payload.Disk,
		payload.Metrics, payload.SnapshotVersion,
	)
}

func (p *MachinePanelControlPlane) ReportDevices(push PushClient, devices map[int][]string, userConns map[int]int, snapshotVersion string) bool {
	if push == nil {
		return false
	}
	return push.SendDeviceReport(devices, userConns, snapshotVersion)
}

func (p *MachinePanelControlPlane) Metrics() APIMetrics {
	api := p.client.SnapshotMetrics()
	return APIMetrics{Success: api.Success, Failure: api.Failure}
}
