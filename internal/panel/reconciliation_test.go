package panel

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestExplicitClearsAndMachineRefreshEvents(t *testing.T) {
	var received []WSEvent
	w := &WSClient{onEvent: func(e WSEvent) { received = append(received, e) }}
	for _, tc := range []struct {
		event, data string
		accepted    bool
	}{
		{WSEventSyncUsers, `{"node_id":9,"users":[]}`, true},
		{WSEventSyncUsers, `{"node_id":9}`, false},
		{WSEventSyncUsers, `{"node_id":9,"users":null}`, false},
		{WSEventSyncDevices, `{"node_id":9,"users":[]}`, true},
		{WSEventSyncDevices, `{"node_id":9,"users":{}}`, true},
		{WSEventSyncDevices, `{"node_id":9,"users":[["1.2.3.4"]]}`, false},
		{WSEventSyncDevices, `{"node_id":9}`, false},
		{WSEventSyncSettings, `{"node_id":9,"base_config":{"traffic_stats_mode":"off"}}`, true},
		{WSEventPullUsers, `{"node_id":9}`, true},
	} {
		before := len(received)
		w.handleDataEvent(wsMessage{Event: tc.event, Data: json.RawMessage(tc.data)})
		if (before != len(received)) != tc.accepted {
			t.Fatalf("wrong delivery for %s %s", tc.event, tc.data)
		}
		if !tc.accepted {
			continue
		}
		e := received[before]
		if e.NodeID != 9 || e.Type != tc.event || (e.Type == WSEventSyncDevices && e.DeviceUsers == nil) || (e.Type == WSEventSyncUsers && e.Users == nil) || (e.Type == WSEventSyncSettings && (e.Settings == nil || e.Settings.TrafficStatsMode != "off")) {
			t.Fatalf("incorrect event %#v", e)
		}
	}
}

func TestEmptyUsersRemainConfirmableWithETags(t *testing.T) {
	ts, c := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("If-None-Match") == "empty" {
			w.WriteHeader(304)
			return
		}
		w.Header().Set("ETag", "empty")
		fmt.Fprint(w, `{"users":[]}`)
	})
	defer ts.Close()
	c.userETag = "nonempty"
	for i := 0; i < 3; i++ {
		users, err := c.GetUsers()
		if err != nil || users == nil || len(users) != 0 {
			t.Fatalf("confirmation %d: %#v, %v", i, users, err)
		}
	}
}

func TestPanelErrorDoesNotLeakRequestOrResponse(t *testing.T) {
	ts, c := newTestServer(func(w http.ResponseWriter, r *http.Request) { http.Error(w, "private-token", 503) })
	_, err := c.GetUsers()
	ts.Close()
	if err == nil || strings.Contains(err.Error(), "private-token") {
		t.Fatal("response leaked")
	}
	_, err = c.GetUsers()
	if err == nil || strings.Contains(err.Error(), "test-token") {
		t.Fatal("URL leaked")
	}
}

func TestReportAtUsesOriginalBillingTimestamp(t *testing.T) {
	ts, c := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		var packet struct {
			RecordAt int64  `json:"record_at"`
			ID       string `json:"report_id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&packet); err != nil || packet.RecordAt != 1234 || packet.ID != "p" {
			t.Errorf("billing metadata missing: %+v", packet)
		}
	})
	defer ts.Close()
	if err := c.ReportAt(context.Background(), 1234, "p", map[int][2]int64{1: {12, 13}}, nil, nil, nil, nil, 0, [2]uint64{}, [2]uint64{}, [2]uint64{}, nil); err != nil {
		t.Fatal(err)
	}
}

func TestAdvertisePullUsersForSingleAndMachine(t *testing.T) {
	for _, machine := range []int{0, 8} {
		expected := "node_id"
		if machine > 0 {
			expected = "machine_id"
		}
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("users_pull") != "1" || r.URL.Query().Get(expected) == "" {
				t.Error("missing capability or identity")
			}
			w.WriteHeader(http.StatusForbidden)
		}))
		w := NewWSClient("ws"+strings.TrimPrefix(ts.URL, "http"), "test", 7, WSClientConfig{MachineID: machine}, nil, nil, nil)
		if err := w.connect(context.Background()); err == nil {
			t.Fatal("expected test server to deny handshake")
		}
		ts.Close()
	}
}

func TestSingleNodePullAndSiblingBaseConfig(t *testing.T) {
	var received []WSEvent
	w := &WSClient{onEvent: func(e WSEvent) { received = append(received, e) }}
	w.handleDataEvent(wsMessage{Event: WSEventPullUsers, Data: json.RawMessage(`[]`)})
	w.handleDataEvent(wsMessage{Event: WSEventSyncConfig, Data: json.RawMessage(`{"config":{"protocol":"vless","server_port":443},"base_config":{"traffic_stats_mode":"privacy"}}`)})
	if len(received) != 2 || received[0].Type != WSEventPullUsers || received[1].Config.BaseConfig.TrafficStatsMode != "privacy" {
		t.Fatalf("missing sync events: %+v", received)
	}
}

func TestResetDuringPullCannotRestoreOldETag(t *testing.T) {
	started := make(chan struct{})
	resume := make(chan struct{})
	ts, c := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-resume
		w.Header().Set("ETag", "obsolete")
		fmt.Fprint(w, "{\"users\":[{\"id\":1}]}")
	})
	defer ts.Close()
	done := make(chan error, 1)
	go func() { _, err := c.GetUsers(); done <- err }()
	<-started
	c.ResetETags()
	close(resume)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if c.userETag != "" {
		t.Fatalf("restored obsolete tag %q", c.userETag)
	}
}
