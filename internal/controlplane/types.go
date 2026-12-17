package controlplane

import (
	"context"

	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/cedar2025/xboard-node/internal/report"
)

type EventType string

const (
	EventPullUsers     EventType = "sync.users.pull"
	EventSyncConfig    EventType = "sync.config"
	EventSyncUsers     EventType = "sync.users"
	EventSyncUserDelta EventType = "sync.user.delta"
	EventSyncDevices   EventType = "sync.devices"
)

type Event struct {
	Type                 EventType
	Config               *model.NodeSpec
	Users                []model.UserSpec
	DeltaAction          string
	DeltaUsers           []model.UserSpec
	DeviceUsers          map[int][]string
	TrafficStatsMode     string
	TrafficStatsInterval int
}

type StatusChange struct {
	Connected   bool
	NeedsResync bool
}

type APIMetrics struct {
	Success uint64
	Failure uint64
}

type Bootstrap struct {
	SnapshotEpoch        string
	PushInterval         int
	PullInterval         int
	TrafficStatsMode     string
	TrafficStatsInterval int
	Push                 PushClient
	Config               *model.NodeSpec
	Users                []model.UserSpec
	Mailbox              *NodeMailbox
}

type Snapshot struct {
	Config               *model.NodeSpec
	Users                []model.UserSpec
	TrafficStatsMode     string
	TrafficStatsInterval int
}

type ReportPayload struct {
	Context         context.Context
	RecordAt        int64
	ReportID        string
	SnapshotVersion string
	Traffic         map[int][2]int64
	TrafficStats    []report.TrafficStat
	Alive           map[int][]string
	Online          map[int]int
	UserConns       map[int]int
	CPU             float64
	Mem             [2]uint64
	Swap            [2]uint64
	Disk            [2]uint64
	Metrics         map[string]interface{}
}

type PushClient interface {
	Run(ctx context.Context)
	IsConnected() bool
	SendDeviceReport(devices map[int][]string, userConns map[int]int, snapshotVersion string) bool
}

type Source interface {
	Initial(ctx context.Context, metricsFn func() map[string]interface{}, events chan<- Event, statuses chan<- StatusChange) (Bootstrap, error)
	Poll(ctx context.Context) (Snapshot, error)
	Discover(ctx context.Context, metricsFn func() map[string]interface{}, events chan<- Event, statuses chan<- StatusChange) (PushClient, error)
	Metrics() APIMetrics
	SupportsPolling() bool
	SupportsDiscovery() bool
}

type Sink interface {
	Report(payload ReportPayload) error
	ReportDevices(push PushClient, devices map[int][]string, userConns map[int]int, snapshotVersion string) bool
	SupportsReporting() bool
	SupportsDeviceReports() bool
}

type ControlPlane interface {
	Source
	Sink
}
