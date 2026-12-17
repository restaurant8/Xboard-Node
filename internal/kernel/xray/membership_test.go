package xray

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/cedar2025/xboard-node/internal/tracker"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/proxy/trojan"
	"github.com/xtls/xray-core/proxy/vless"
)

type rejectNew struct{ current *protocol.MemoryUser }

func (m *rejectNew) AddUser(_ context.Context, u *protocol.MemoryUser) error {
	if u.Account.(*trojan.MemoryAccount).Password == "new" {
		return errors.New("rejected")
	}
	m.current = u
	return nil
}
func (m *rejectNew) RemoveUser(_ context.Context, email string) error { m.current = nil; return nil }

func TestAccountChangeRollback(t *testing.T) {
	old := []model.UserSpec{{ID: 1, UUID: "old"}}
	add, remove := kernel.UserDiff(old, []model.UserSpec{{ID: 1, UUID: "new"}})
	if len(add) != 1 || len(remove) != 1 {
		t.Fatal("missing replacement")
	}
	m := &rejectNew{}
	err := replaceAccounts(m, "trojan", &model.NodeSpec{}, add, remove)
	if err == nil || m.current == nil || m.current.Account.(*trojan.MemoryAccount).Password != "old" {
		t.Fatal("failed replacement did not restore account")
	}
}

func TestRotateOnlyVLESSAccount(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	ln.Close()
	x := New(config.KernelConfig{Type: "xray", LogLevel: "none"})
	nc := &model.NodeSpec{Protocol: "vless", ListenIP: "127.0.0.1", ServerPort: port, Network: "tcp"}
	first := []model.UserSpec{{ID: 1, UUID: "11111111-1111-1111-1111-111111111111"}}
	second := []model.UserSpec{{ID: 1, UUID: "22222222-2222-2222-2222-222222222222"}}
	if err := x.Start(nc, first, kernel.TLSCert{}); err != nil {
		t.Fatal(err)
	}
	defer x.Stop()
	before := x.instance
	added, removed, err := x.UpdateUsers(second)
	if err != nil || added != 1 || removed != 1 || x.instance != before || !x.IsRunning() {
		t.Fatalf("replacement failed %d %d %v", added, removed, err)
	}
	x.mu.Lock()
	um, err := x.getUserManager()
	x.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	got := um.GetUser(context.Background(), userEmail(1))
	if got == nil || got.Account.(*vless.MemoryAccount).ID.String() != second[0].UUID {
		t.Fatal("active credential did not rotate")
	}
}

func TestRejoinDoesNotReplayCumulativeTraffic(t *testing.T) {
	users := []model.UserSpec{{ID: 1}, {ID: 2}}
	x, mgr := newStatsBackedXray(t, users, nil)
	up := mustRegisterCounter(t, mgr, counterName(1, "uplink"))
	down := mustRegisterCounter(t, mgr, counterName(1, "downlink"))
	tr := tracker.New()
	sample := func() {
		counters, _, _, _, err := x.GetUserTraffic(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		tr.Process(counters, nil, 0)
	}
	up.Add(100)
	down.Add(90)
	sample()
	if tr.FlushTraffic()[1] != [2]int64{100, 90} {
		t.Fatal("initial traffic mismatch")
	}
	x.users = users[1:]
	x.pruneTraffic()
	sample()
	x.users = users
	sample()
	if len(tr.FlushTraffic()) > 0 {
		t.Fatal("historical traffic repeated")
	}
	up.Add(12)
	down.Add(23)
	tr.Process(x.StopAndCollect(), nil, 0)
	if tr.FlushTraffic()[1] != [2]int64{12, 23} {
		t.Fatal("missing shutdown tail")
	}
}
