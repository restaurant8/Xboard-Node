package controlplane

import (
	"context"
	"fmt"
	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/cedar2025/xboard-node/internal/panel"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestPollRefetchesUncommittedConfig(t *testing.T) {
	var users atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/config") {
			if r.Header.Get("If-None-Match") != "" {
				w.WriteHeader(304)
				return
			}
			w.Header().Set("ETag", "new")
			fmt.Fprint(w, `{"protocol":"vless","server_port":443}`)
			return
		}
		if users.Add(1)%2 == 1 {
			w.WriteHeader(503)
			return
		}
		fmt.Fprint(w, `{"users":[]}`)
	}))
	defer srv.Close()
	cfg := config.PanelConfig{URL: srv.URL, NodeID: 1, Token: "test"}
	client := panel.NewClient(cfg)
	for _, cp := range []Source{NewPanelControlPlane(cfg, config.WSConfig{}, config.KernelConfig{Type: "xray"}), NewMachinePanelControlPlane(client, config.KernelConfig{Type: "xray"}, nil, nil)} {
		if _, err := cp.Poll(context.Background()); err == nil {
			t.Fatal("expected users error")
		}
		snapshot, err := cp.Poll(context.Background())
		if err != nil || snapshot.Config == nil || snapshot.Users == nil {
			t.Fatalf("incomplete retry %+v %v", snapshot, err)
		}
	}
}

func TestMailboxExplicitRemovalAndSettings(t *testing.T) {
	m := NewNodeMailbox()
	m.MarkReady()
	one := []model.UserSpec{{ID: 7, UUID: "old"}}
	m.SeedBaseline(one, nil)
	m.Apply(Event{Type: EventSyncUserDelta, DeltaAction: "remove", DeltaUsers: one})
	event, err := TranslateWSEvent(panel.WSEvent{Type: panel.WSEventSyncSettings, Settings: &panel.BaseConfig{TrafficStatsMode: "privacy"}}, config.KernelConfig{Type: "xray"})
	if err != nil {
		t.Fatal(err)
	}
	m.Apply(event)
	m.Apply(Event{Type: EventPullUsers})
	state := m.DrainIfReady()
	if !state.ExplicitClear || state.Users == nil || !state.NeedsReconcile || state.TrafficStatsMode != "privacy" {
		t.Fatalf("missing control state %+v", state)
	}
	m.Apply(Event{Type: EventSyncUsers, Users: []model.UserSpec{}})
	if m.DrainIfReady().ExplicitClear {
		t.Fatal("full clear must require confirmation")
	}
}
