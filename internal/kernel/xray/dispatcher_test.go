package xray

import (
	"context"
	"errors"
	"fmt"
	stdnet "net"
	"sync"
	"testing"

	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport"
)

func newTestDispatcher() *LimitDispatcher {
	return &LimitDispatcher{
		activeIPs: make(map[string]map[string]int),
		userConns: make(map[string]int),
	}
}

type nopReader struct{}

func (nopReader) ReadMultiBuffer() (buf.MultiBuffer, error) { return nil, nil }

func TestLimitDispatcher_DeviceLimitCheck(t *testing.T) {
	ld := newTestDispatcher()

	users := []model.UserSpec{
		{ID: 1, UUID: "uuid-1", DeviceLimit: 2, SpeedLimit: 0},
		{ID: 2, UUID: "uuid-2", DeviceLimit: 0, SpeedLimit: 10},
	}

	emailToUID := make(map[string]int)
	deviceLimits := make(map[string]int)
	speedLimits := make(map[string]int)
	for _, u := range users {
		email := userEmail(u.ID)
		emailToUID[email] = u.ID
		if u.DeviceLimit > 0 {
			deviceLimits[email] = u.DeviceLimit
		}
		if u.SpeedLimit > 0 {
			speedLimits[email] = u.SpeedLimit
		}
	}
	ld.UpdateLimits(emailToUID, deviceLimits, speedLimits)

	email1 := userEmail(1)

	// First IP should be allowed
	if ld.checkDeviceLimit(email1, "1.1.1.1") {
		t.Error("first IP should be allowed")
	}

	// Second IP should be allowed (limit=2)
	if ld.checkDeviceLimit(email1, "2.2.2.2") {
		t.Error("second IP should be allowed")
	}

	// Third unique IP should be rejected
	if !ld.checkDeviceLimit(email1, "3.3.3.3") {
		t.Error("third IP should be rejected (limit=2)")
	}

	// Same IP as first should be allowed (already connected)
	if ld.checkDeviceLimit(email1, "1.1.1.1") {
		t.Error("same IP should always be allowed")
	}

	// User 2 has no device limit — should always be allowed
	email2 := userEmail(2)
	for i := 0; i < 10; i++ {
		ip := "10.0.0." + string(rune('0'+i))
		if ld.checkDeviceLimit(email2, ip) {
			t.Errorf("user with no device limit should always be allowed (ip=%s)", ip)
		}
	}
}

func TestLimitDispatcher_DelConn(t *testing.T) {
	ld := newTestDispatcher()

	email := userEmail(1)
	deviceLimits := map[string]int{email: 2}
	ld.UpdateLimits(map[string]int{email: 1}, deviceLimits, nil)

	// Add 2 IPs
	ld.checkDeviceLimit(email, "1.1.1.1")
	ld.checkDeviceLimit(email, "2.2.2.2")

	// Third should be rejected
	if !ld.checkDeviceLimit(email, "3.3.3.3") {
		t.Error("third IP should be rejected")
	}

	// Remove first IP
	ld.delConn(email, "1.1.1.1")

	// Now third IP should be allowed
	if ld.checkDeviceLimit(email, "3.3.3.3") {
		t.Error("after deleting one IP, new IP should be allowed")
	}
}

func TestLimitDispatcher_GetConnectionState(t *testing.T) {
	ld := newTestDispatcher()

	email1 := userEmail(1)
	email2 := userEmail(2)
	ld.UpdateLimits(map[string]int{email1: 1, email2: 2}, nil, nil)

	ld.addUnlimitedIP(email1, "1.1.1.1")
	ld.addUnlimitedIP(email1, "2.2.2.2")
	ld.addUnlimitedIP(email2, "3.3.3.3")

	ld.incUserConn(email1)
	ld.incUserConn(email1)
	ld.incUserConn(email1)
	ld.incUserConn(email2)
	ld.incUserConn(email2)
	ld.connCount.Store(5)

	aliveIPs, userConns, connCount := ld.GetConnectionState()

	if connCount != 5 {
		t.Errorf("expected connCount=5, got %d", connCount)
	}
	if userConns[1] != 3 || userConns[2] != 2 {
		t.Errorf("userConns = %#v, want map[1:3 2:2]", userConns)
	}
	if len(aliveIPs[1]) != 2 {
		t.Errorf("user 1 IPs: got %d, want 2", len(aliveIPs[1]))
	}
	if len(aliveIPs[2]) != 1 {
		t.Errorf("user 2 IPs: got %d, want 1", len(aliveIPs[2]))
	}
}

func TestLimitDispatcher_PerUserTCPAndUDPConcurrencyLifecycle(t *testing.T) {
	ld := newTestDispatcher()
	email := userEmail(42)
	ld.UpdateLimits(map[string]int{email: 42}, nil, nil)

	// Same IP opens 40 TCP connections + 10 UDP sessions => 1 IP, 50 concurrent connections.
	tcpLinks := make([]*transport.Link, 0, 40)
	for i := 0; i < 40; i++ {
		if ld.checkDeviceLimit(email, "198.51.100.7") {
			t.Fatalf("unexpected TCP reject at %d", i)
		}
		link := &transport.Link{Writer: &noopBufWriter{}}
		ld.trackLink(link, email, "198.51.100.7")
		tcpLinks = append(tcpLinks, link)
	}
	udpLinks := make([]*transport.Link, 0, 10)
	for i := 0; i < 10; i++ {
		if ld.checkDeviceLimit(email, "198.51.100.7") {
			t.Fatalf("unexpected UDP reject at %d", i)
		}
		link := &transport.Link{Writer: &noopBufWriter{}}
		ld.trackLink(link, email, "198.51.100.7")
		udpLinks = append(udpLinks, link)
	}

	aliveIPs, userConns, connCount := ld.GetConnectionState()
	if len(aliveIPs[42]) != 1 || !aliveIPs[42]["198.51.100.7"] {
		t.Fatalf("aliveIPs[42] = %#v, want 1 IP", aliveIPs[42])
	}
	if userConns[42] != 50 || connCount != 50 {
		t.Fatalf("got userConns=%d connCount=%d, want 50/50", userConns[42], connCount)
	}

	// Close 20 TCP connections => 30 concurrent connections, IP still 1.
	for i := 0; i < 20; i++ {
		_ = common.Close(tcpLinks[i].Writer)
	}
	aliveIPs, userConns, connCount = ld.GetConnectionState()
	if len(aliveIPs[42]) != 1 {
		t.Fatalf("aliveIPs[42] after closing 20 TCP = %#v, want 1", aliveIPs[42])
	}
	if userConns[42] != 30 || connCount != 30 {
		t.Fatalf("after closing 20 TCP got userConns=%d connCount=%d, want 30/30", userConns[42], connCount)
	}

	// Close remaining 20 TCP connections => 10 UDP sessions still keep IP=1 and conns=10.
	for i := 20; i < 40; i++ {
		_ = common.Close(tcpLinks[i].Writer)
	}
	aliveIPs, userConns, connCount = ld.GetConnectionState()
	if len(aliveIPs[42]) != 1 || userConns[42] != 10 || connCount != 10 {
		t.Fatalf("with 10 UDP left got ips=%#v userConns=%d connCount=%d", aliveIPs[42], userConns[42], connCount)
	}

	// Close all UDP sessions => drains to 0 and cleans up map keys (no memory retention).
	for _, l := range udpLinks {
		_ = common.Close(l.Writer)
	}
	aliveIPs, userConns, connCount = ld.GetConnectionState()
	if len(aliveIPs[42]) != 0 || userConns[42] != 0 || connCount != 0 {
		t.Fatalf("after closing all got ips=%#v userConns=%d connCount=%d, want 0", aliveIPs[42], userConns[42], connCount)
	}
	ld.connStatsMu.Lock()
	remainingUserConns := len(ld.userConns)
	remainingActiveIPs := len(ld.activeIPs)
	ld.connStatsMu.Unlock()
	if remainingUserConns != 0 || remainingActiveIPs != 0 {
		t.Fatalf("stale keys retained after drain: userConns=%d activeIPs=%d", remainingUserConns, remainingActiveIPs)
	}
}

func TestLimitDispatcher_UDPCountsTowardDeviceLimitAndDynamicSwitch(t *testing.T) {
	ld := newTestDispatcher()
	email := userEmail(77)

	// Start unlimited with an existing connection from 1.1.1.1
	ld.UpdateLimits(map[string]int{email: 77}, nil, nil)
	if ld.checkDeviceLimit(email, "1.1.1.1") {
		t.Fatal("unlimited user should be allowed")
	}
	link1 := &transport.Link{Writer: &noopBufWriter{}}
	ld.trackLink(link1, email, "1.1.1.1")

	// Dynamically enforce device_limit = 2; existing 1.1.1.1 must still count!
	ld.UpdateLimits(map[string]int{email: 77}, map[string]int{email: 2}, nil)
	// Pure UDP from 2.2.2.2 takes slot 2
	if ld.checkDeviceLimit(email, "2.2.2.2") {
		t.Fatal("second IP over UDP should be allowed within limit=2")
	}
	link2 := &transport.Link{Writer: &noopBufWriter{}}
	ld.trackLink(link2, email, "2.2.2.2")

	// Pure UDP from 3.3.3.3 must now be rejected (limit=2 occupied by 1.1.1.1 + 2.2.2.2)
	if !ld.checkDeviceLimit(email, "3.3.3.3") {
		t.Fatal("third IP over UDP should be rejected when limit=2")
	}

	// Closing original link1 frees slot 1 so 3.3.3.3 is accepted
	_ = common.Close(link1.Writer)
	if ld.checkDeviceLimit(email, "3.3.3.3") {
		t.Fatal("after closing first link, third IP should be allowed")
	}
	ld.delConn(email, "3.3.3.3")
	_ = common.Close(link2.Writer)
}

func TestLimitDispatcher_FullLimitRejectsEveryNewIP(t *testing.T) {
	for _, proto := range []string{"TCP", "UDP"} {
		t.Run(proto, func(t *testing.T) {
			ld := newTestDispatcher()
			email := userEmail(77)
			ld.UpdateLimits(map[string]int{email: 77}, map[string]int{email: 1}, nil)
			if ld.checkDeviceLimit(email, "9.9.9.9") {
				t.Fatal("first source must be admitted")
			}
			first := &transport.Link{Writer: &noopBufWriter{}}
			ld.trackLink(first, email, "9.9.9.9")
			for _, ip := range []string{"8.8.8.8", "7.7.7.7", "99.1.1.1"} {
				if !ld.checkDeviceLimit(email, ip) {
					t.Fatalf("full limit admitted new source %s", ip)
				}
			}
			// Same IP may open another protocol without consuming another slot.
			if ld.checkDeviceLimit(email, "9.9.9.9") {
				t.Fatal("same source must retain its slot across TCP/UDP")
			}
			second := &transport.Link{Writer: &noopBufWriter{}}
			ld.trackLink(second, email, "9.9.9.9")
			_ = common.Close(first.Writer)
			if !ld.checkDeviceLimit(email, "7.7.7.7") {
				t.Fatal("closing one of two sessions must not free the source slot")
			}
			_ = common.Close(second.Writer)
			if ld.checkDeviceLimit(email, "7.7.7.7") {
				t.Fatal("draining the old source must free its slot")
			}
			ld.delConn(email, "7.7.7.7")
			ips, counts, total := ld.GetConnectionState()
			if len(ips) != 0 || len(counts) != 0 || total != 0 {
				t.Fatalf("state did not drain: ips=%v counts=%v total=%d", ips, counts, total)
			}
		})
	}
}

func TestLimitDispatcher_ConcurrentAdmissionCannotExceedLimit(t *testing.T) {
	ld := newTestDispatcher()
	email := userEmail(77)
	ld.UpdateLimits(map[string]int{email: 77}, map[string]int{email: 4}, nil)
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ip := fmt.Sprintf("198.51.100.%d", i+1)
			if !ld.checkDeviceLimit(email, ip) {
				ld.trackLink(&transport.Link{Writer: &noopBufWriter{}}, email, ip)
			}
		}(i)
	}
	wg.Wait()
	ips, counts, total := ld.GetConnectionState()
	if len(ips[77]) != 4 || counts[77] != 4 || total != 4 {
		t.Fatalf("limit=4: ips=%v counts=%v total=%d", ips, counts, total)
	}
}

type noopBufWriter struct{}

func (noopBufWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	buf.ReleaseMulti(mb)
	return nil
}

func TestLimitDispatcher_ResetConns(t *testing.T) {
	ld := newTestDispatcher()

	ld.connStatsMu.Lock()
	ld.activeIPs["user@1"] = map[string]int{"1.1.1.1": 1}
	ld.connStatsMu.Unlock()
	ld.connCount.Store(3)

	ld.ResetConns()

	ld.connStatsMu.Lock()
	ipCount := len(ld.activeIPs)
	ld.connStatsMu.Unlock()
	if ipCount != 0 {
		t.Error("activeIPs should be empty after reset")
	}

	if ld.connCount.Load() != 0 {
		t.Error("connCount should be 0 after reset")
	}
}

func TestLimitDispatcher_UnlimitedUserFastPath(t *testing.T) {
	ld := newTestDispatcher()

	email := userEmail(1)
	// No device limit set for this user
	ld.UpdateLimits(map[string]int{email: 1}, nil, nil)

	// Should allow unlimited user
	for i := 0; i < 100; i++ {
		ip := "10.0.0." + string(rune('0'+i%10))
		if ld.checkDeviceLimit(email, ip) {
			t.Errorf("unlimited user should always be allowed (ip=%s)", ip)
		}
	}

	// Verify IPs are tracked
	aliveIPs, _, _ := ld.GetConnectionState()
	if len(aliveIPs[1]) == 0 {
		t.Error("should have tracked some IPs")
	}
}

// TestLimitDispatcher_UnlimitedTCPHandoverNoIPLoss verifies that rapid concurrent
// close-old / open-new TCP handovers on the same IP for an unlimited user never
// lose the active source IP (regression for the sync.Map LoadOrStore/Delete race).
func TestLimitDispatcher_UnlimitedTCPHandoverNoIPLoss(t *testing.T) {
	ld := newTestDispatcher()
	email := userEmail(99)
	ld.UpdateLimits(map[string]int{email: 99}, nil, nil)
	const ip = "198.51.100.99"

	for round := 0; round < 5; round++ {
		if ld.checkDeviceLimit(email, ip) {
			t.Fatalf("round %d: initial TCP rejected", round)
		}
		cur := &transport.Link{Writer: &noopBufWriter{}}
		ld.trackLink(cur, email, ip)

		for step := 0; step < 200; step++ {
			prev := cur
			next := &transport.Link{Writer: &noopBufWriter{}}
			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				_ = common.Close(prev.Writer)
			}()
			go func() {
				defer wg.Done()
				ld.checkDeviceLimit(email, ip)
				ld.trackLink(next, email, ip)
			}()
			wg.Wait()
			cur = next

			aliveIPs, userConns, _ := ld.GetConnectionState()
			if userConns[99] != 1 {
				t.Fatalf("round %d step %d: userConns=%d, want 1", round, step, userConns[99])
			}
			if !aliveIPs[99][ip] {
				t.Fatalf("round %d step %d: active TCP connection present (userConns=1) but IP %s missing from aliveIPs=%#v", round, step, ip, aliveIPs[99])
			}
		}

		_ = common.Close(cur.Writer)
		aliveIPs, userConns, _ := ld.GetConnectionState()
		if len(aliveIPs[99]) != 0 || userConns[99] != 0 {
			t.Fatalf("round %d: expected clean drain after final close, got ips=%#v conns=%d", round, aliveIPs[99], userConns[99])
		}
	}

	ld.connStatsMu.Lock()
	remActive := len(ld.activeIPs)
	remConns := len(ld.userConns)
	ld.connStatsMu.Unlock()
	if remActive != 0 || remConns != 0 {
		t.Fatalf("expected zero retained keys after drain, got activeIPs=%d userConns=%d", remActive, remConns)
	}
}

func TestLimitDispatcher_TrackLinkPreservesReader(t *testing.T) {
	ld := newTestDispatcher()
	email := userEmail(1)
	ld.UpdateLimits(map[string]int{email: 1}, map[string]int{email: 1}, nil)

	origReader := nopReader{}
	origWriter := &closeTrackingWriter{Writer: buf.Discard, onClose: func() {}}
	link := &transport.Link{Reader: origReader, Writer: origWriter}

	ld.trackLink(link, email, "1.1.1.1")

	if link.Reader != origReader {
		t.Fatal("trackLink must not replace link.Reader")
	}
	if link.Writer == origWriter {
		t.Fatal("trackLink should wrap link.Writer for lifecycle callbacks")
	}
}

func TestLimitDispatcher_CloseTrackingWriterReleasesConn(t *testing.T) {
	ld := newTestDispatcher()
	email := userEmail(1)
	ld.UpdateLimits(map[string]int{email: 1}, map[string]int{email: 1}, nil)
	if ld.checkDeviceLimit(email, "1.1.1.1") {
		t.Fatal("first connection should be allowed")
	}

	link := &transport.Link{Reader: nopReader{}, Writer: buf.Discard}
	ld.trackLink(link, email, "1.1.1.1")

	if got := ld.connCount.Load(); got != 1 {
		t.Fatalf("expected connCount=1 after tracking, got %d", got)
	}
	cw, ok := link.Writer.(*closeTrackingWriter)
	if !ok {
		t.Fatal("expected closeTrackingWriter wrapper")
	}
	if err := cw.Close(); err != nil {
		t.Fatalf("closeTrackingWriter.Close() error = %v", err)
	}
	if got := ld.connCount.Load(); got != 0 {
		t.Fatalf("expected connCount=0 after close, got %d", got)
	}
	if ld.checkDeviceLimit(email, "2.2.2.2") {
		t.Fatal("device slot should be released after writer close")
	}
}

type stubInnerDispatcher struct {
	dispatchFn     func(ctx context.Context, dest xnet.Destination) (*transport.Link, error)
	dispatchLinkFn func(ctx context.Context, dest xnet.Destination, link *transport.Link) error
}

func (s *stubInnerDispatcher) Type() interface{} { return routing.DispatcherType() }
func (s *stubInnerDispatcher) Start() error      { return nil }
func (s *stubInnerDispatcher) Close() error      { return nil }
func (s *stubInnerDispatcher) Dispatch(ctx context.Context, dest xnet.Destination) (*transport.Link, error) {
	if s.dispatchFn != nil {
		return s.dispatchFn(ctx, dest)
	}
	return &transport.Link{Reader: nopReader{}, Writer: &noopBufWriter{}}, nil
}
func (s *stubInnerDispatcher) DispatchLink(ctx context.Context, dest xnet.Destination, link *transport.Link) error {
	if s.dispatchLinkFn != nil {
		return s.dispatchLinkFn(ctx, dest, link)
	}
	return nil
}

func sessionCtxWithSource(email string, addr xnet.Address) context.Context {
	si := &session.Inbound{
		User: &protocol.MemoryUser{Email: email},
		Source: xnet.Destination{
			Network: xnet.Network_TCP,
			Address: addr,
			Port:    12345,
		},
	}
	return session.ContextWithInbound(context.Background(), si)
}

func TestLimitDispatcher_IdentifyAndCheckNonIPAndMappedIPv6(t *testing.T) {
	ld := newTestDispatcher()
	email := userEmail(5)
	ld.UpdateLimits(map[string]int{email: 5}, map[string]int{email: 1}, nil)

	// Nil source address must not panic or pollute activeIPs with "<nil>".
	gotEmail, gotIP, _, err := ld.identifyAndCheck(sessionCtxWithSource(email, nil))
	if err != nil || gotEmail != email || gotIP != "" {
		t.Fatalf("nil addr: got (%q, %q, %v), want (%q, \"\", nil)", gotEmail, gotIP, err, email)
	}

	// Domain source address must not panic or pollute activeIPs.
	gotEmail, gotIP, _, err = ld.identifyAndCheck(sessionCtxWithSource(email, xnet.DomainAddress("client.example.com")))
	if err != nil || gotEmail != email || gotIP != "" {
		t.Fatalf("domain addr: got (%q, %q, %v), want (%q, \"\", nil)", gotEmail, gotIP, err, email)
	}

	aliveIPs, _, _ := ld.GetConnectionState()
	if len(aliveIPs) != 0 {
		t.Fatalf("non-IP addresses must not occupy device slots, got %#v", aliveIPs)
	}

	// IPv4-mapped IPv6 (::ffff:192.0.2.10) and IPv4 (192.0.2.10) must normalize
	// to the same canonical IPv4 string and share 1 device slot.
	mappedIP := stdnet.ParseIP("::ffff:192.0.2.10")
	_, gotIP, _, err = ld.identifyAndCheck(sessionCtxWithSource(email, xnet.IPAddress(mappedIP)))
	if err != nil || gotIP != "192.0.2.10" {
		t.Fatalf("mapped IPv6: got (%q, %v), want (\"192.0.2.10\", nil)", gotIP, err)
	}
	_, gotIP, _, err = ld.identifyAndCheck(sessionCtxWithSource(email, xnet.IPAddress(stdnet.IPv4(192, 0, 2, 10))))
	if err != nil || gotIP != "192.0.2.10" {
		t.Fatalf("IPv4 same host with limit=1 must share slot, got (%q, %v)", gotIP, err)
	}

	// A genuinely different pure IPv6 address must be rejected when limit=1 is full.
	if _, _, _, err := ld.identifyAndCheck(sessionCtxWithSource(email, xnet.IPAddress(stdnet.ParseIP("2001:db8::1")))); err == nil {
		t.Fatal("second distinct IP (IPv6) must be rejected when limit=1 is occupied")
	}

	aliveIPs, _, _ = ld.GetConnectionState()
	if len(aliveIPs[5]) != 1 || !aliveIPs[5]["192.0.2.10"] {
		t.Fatalf("unexpected aliveIPs: %#v", aliveIPs)
	}
}

func TestLimitDispatcher_DispatchRollbackOnErrorNilAndPanic(t *testing.T) {
	dest := xnet.TCPDestination(xnet.IPAddress(stdnet.IPv4(8, 8, 8, 8)), 443)
	email := userEmail(11)

	t.Run("error", func(t *testing.T) {
		ld := newTestDispatcher()
		ld.innerDisp = &stubInnerDispatcher{
			dispatchFn: func(context.Context, xnet.Destination) (*transport.Link, error) {
				return nil, errors.New("boom")
			},
		}
		ld.UpdateLimits(map[string]int{email: 11}, map[string]int{email: 1}, nil)

		if _, err := ld.Dispatch(sessionCtxWithSource(email, xnet.IPAddress(stdnet.IPv4(1, 1, 1, 1))), dest); err == nil {
			t.Fatal("expected dispatch error")
		}
		ips, conns, total := ld.GetConnectionState()
		if len(ips) != 0 || len(conns) != 0 || total != 0 {
			t.Fatalf("error path leaked state: ips=%v conns=%v total=%d", ips, conns, total)
		}
	})

	t.Run("nil link", func(t *testing.T) {
		ld := newTestDispatcher()
		ld.innerDisp = &stubInnerDispatcher{
			dispatchFn: func(context.Context, xnet.Destination) (*transport.Link, error) {
				return nil, nil
			},
		}
		ld.UpdateLimits(map[string]int{email: 11}, map[string]int{email: 1}, nil)

		link, err := ld.Dispatch(sessionCtxWithSource(email, xnet.IPAddress(stdnet.IPv4(1, 1, 1, 1))), dest)
		if err != nil || link != nil {
			t.Fatalf("got (%v, %v), want (nil, nil)", link, err)
		}
		ips, conns, total := ld.GetConnectionState()
		if len(ips) != 0 || len(conns) != 0 || total != 0 {
			t.Fatalf("nil link leaked state: ips=%v conns=%v total=%d", ips, conns, total)
		}
	})

	t.Run("panic", func(t *testing.T) {
		ld := newTestDispatcher()
		ld.innerDisp = &stubInnerDispatcher{
			dispatchFn: func(context.Context, xnet.Destination) (*transport.Link, error) {
				panic("inner dispatch panic")
			},
		}
		ld.UpdateLimits(map[string]int{email: 11}, map[string]int{email: 1}, nil)

		panicked := false
		func() {
			defer func() {
				if r := recover(); r != nil {
					panicked = true
				}
			}()
			_, _ = ld.Dispatch(sessionCtxWithSource(email, xnet.IPAddress(stdnet.IPv4(1, 1, 1, 1))), dest)
		}()
		if !panicked {
			t.Fatal("expected panic to propagate")
		}
		ips, conns, total := ld.GetConnectionState()
		if len(ips) != 0 || len(conns) != 0 || total != 0 {
			t.Fatalf("panic path leaked state: ips=%v conns=%v total=%d", ips, conns, total)
		}
		if ld.checkDeviceLimit(email, "2.2.2.2") {
			t.Fatal("slot must be available after panic rollback")
		}
	})
}

func TestLimitDispatcher_DispatchLinkNoLeak(t *testing.T) {
	dest := xnet.TCPDestination(xnet.IPAddress(stdnet.IPv4(8, 8, 8, 8)), 443)
	email := userEmail(12)

	t.Run("normal return without writer close", func(t *testing.T) {
		ld := newTestDispatcher()
		var observedDuringCall int
		ld.innerDisp = &stubInnerDispatcher{
			dispatchLinkFn: func(_ context.Context, _ xnet.Destination, link *transport.Link) error {
				_, conns, total := ld.GetConnectionState()
				if conns[12] != 1 || total != 1 {
					t.Errorf("during DispatchLink got conns=%v total=%d, want 1/1", conns, total)
				}
				observedDuringCall = total
				// Intentionally return nil without closing link.Writer.
				return nil
			},
		}
		ld.UpdateLimits(map[string]int{email: 12}, map[string]int{email: 1}, nil)

		link := &transport.Link{Reader: nopReader{}, Writer: &noopBufWriter{}}
		if err := ld.DispatchLink(sessionCtxWithSource(email, xnet.IPAddress(stdnet.IPv4(1, 1, 1, 1))), dest, link); err != nil {
			t.Fatalf("DispatchLink error = %v", err)
		}
		if observedDuringCall != 1 {
			t.Fatalf("observedDuringCall = %d, want 1", observedDuringCall)
		}
		ips, conns, total := ld.GetConnectionState()
		if len(ips) != 0 || len(conns) != 0 || total != 0 {
			t.Fatalf("normal DispatchLink leaked state: ips=%v conns=%v total=%d", ips, conns, total)
		}
	})

	t.Run("normal return with writer already closed is idempotent", func(t *testing.T) {
		ld := newTestDispatcher()
		ld.UpdateLimits(map[string]int{email: 12}, map[string]int{email: 2}, nil)
		// Keep a sibling active connection so any double-release would corrupt its counts.
		if ld.checkDeviceLimit(email, "1.1.1.1") {
			t.Fatal("sibling admit failed")
		}
		sibling := &transport.Link{Reader: nopReader{}, Writer: &noopBufWriter{}}
		ld.trackLink(sibling, email, "1.1.1.1")

		ld.innerDisp = &stubInnerDispatcher{
			dispatchLinkFn: func(_ context.Context, _ xnet.Destination, link *transport.Link) error {
				_ = common.Close(link.Writer)
				common.Interrupt(link.Writer)
				return nil
			},
		}
		link := &transport.Link{Reader: nopReader{}, Writer: &noopBufWriter{}}
		if err := ld.DispatchLink(sessionCtxWithSource(email, xnet.IPAddress(stdnet.IPv4(1, 1, 1, 1))), dest, link); err != nil {
			t.Fatalf("DispatchLink error = %v", err)
		}
		ips, conns, total := ld.GetConnectionState()
		if !ips[12]["1.1.1.1"] || conns[12] != 1 || total != 1 {
			t.Fatalf("double release corrupted sibling state: ips=%v conns=%v total=%d", ips, conns, total)
		}
		_ = common.Close(sibling.Writer)
	})

	t.Run("error return", func(t *testing.T) {
		ld := newTestDispatcher()
		ld.innerDisp = &stubInnerDispatcher{
			dispatchLinkFn: func(context.Context, xnet.Destination, *transport.Link) error {
				return errors.New("outbound failed")
			},
		}
		ld.UpdateLimits(map[string]int{email: 12}, map[string]int{email: 1}, nil)

		link := &transport.Link{Reader: nopReader{}, Writer: &noopBufWriter{}}
		if err := ld.DispatchLink(sessionCtxWithSource(email, xnet.IPAddress(stdnet.IPv4(1, 1, 1, 1))), dest, link); err == nil {
			t.Fatal("expected error")
		}
		ips, conns, total := ld.GetConnectionState()
		if len(ips) != 0 || len(conns) != 0 || total != 0 {
			t.Fatalf("error DispatchLink leaked state: ips=%v conns=%v total=%d", ips, conns, total)
		}
	})

	t.Run("panic", func(t *testing.T) {
		ld := newTestDispatcher()
		ld.innerDisp = &stubInnerDispatcher{
			dispatchLinkFn: func(context.Context, xnet.Destination, *transport.Link) error {
				panic("outbound panic")
			},
		}
		ld.UpdateLimits(map[string]int{email: 12}, map[string]int{email: 1}, nil)

		link := &transport.Link{Reader: nopReader{}, Writer: &noopBufWriter{}}
		panicked := false
		func() {
			defer func() {
				if r := recover(); r != nil {
					panicked = true
				}
			}()
			_ = ld.DispatchLink(sessionCtxWithSource(email, xnet.IPAddress(stdnet.IPv4(1, 1, 1, 1))), dest, link)
		}()
		if !panicked {
			t.Fatal("expected panic to propagate")
		}
		ips, conns, total := ld.GetConnectionState()
		if len(ips) != 0 || len(conns) != 0 || total != 0 {
			t.Fatalf("panic DispatchLink leaked state: ips=%v conns=%v total=%d", ips, conns, total)
		}
	})

	t.Run("nil link", func(t *testing.T) {
		ld := newTestDispatcher()
		ld.innerDisp = &stubInnerDispatcher{
			dispatchLinkFn: func(context.Context, xnet.Destination, *transport.Link) error {
				return errors.New("nil link")
			},
		}
		ld.UpdateLimits(map[string]int{email: 12}, map[string]int{email: 1}, nil)

		if err := ld.DispatchLink(sessionCtxWithSource(email, xnet.IPAddress(stdnet.IPv4(1, 1, 1, 1))), dest, nil); err == nil {
			t.Fatal("expected error")
		}
		ips, conns, total := ld.GetConnectionState()
		if len(ips) != 0 || len(conns) != 0 || total != 0 {
			t.Fatalf("nil link DispatchLink leaked state: ips=%v conns=%v total=%d", ips, conns, total)
		}
	})
}

func TestLimitDispatcher_ResetConnsGuardsLateClose(t *testing.T) {
	ld := newTestDispatcher()
	email := userEmail(15)
	ld.UpdateLimits(map[string]int{email: 15}, map[string]int{email: 2}, nil)

	if ld.checkDeviceLimit(email, "1.1.1.1") {
		t.Fatal("admit failed")
	}
	oldLink := &transport.Link{Reader: nopReader{}, Writer: &noopBufWriter{}}
	ld.trackLink(oldLink, email, "1.1.1.1")

	ld.ResetConns()

	// Late close from pre-reset connection must not make connCount negative.
	_ = common.Close(oldLink.Writer)
	if got := ld.connCount.Load(); got != 0 {
		t.Fatalf("connCount after late close = %d, want 0", got)
	}

	// Open a new connection after ResetConns and verify another stale close cannot corrupt it.
	if ld.checkDeviceLimit(email, "1.1.1.1") {
		t.Fatal("post-reset admit failed")
	}
	curLink := &transport.Link{Reader: nopReader{}, Writer: &noopBufWriter{}}
	ld.trackLink(curLink, email, "1.1.1.1")

	// Simulate an unclosed pre-reset link closing now.
	ld.ResetConns()
	if ld.checkDeviceLimit(email, "2.2.2.2") {
		t.Fatal("second post-reset admit failed")
	}
	freshLink := &transport.Link{Reader: nopReader{}, Writer: &noopBufWriter{}}
	ld.trackLink(freshLink, email, "2.2.2.2")

	_ = common.Close(curLink.Writer)

	ips, conns, total := ld.GetConnectionState()
	if !ips[15]["2.2.2.2"] || conns[15] != 1 || total != 1 {
		t.Fatalf("stale close corrupted post-reset state: ips=%v conns=%v total=%d", ips, conns, total)
	}
	_ = common.Close(freshLink.Writer)
}

func TestLimitDispatcher_GetConnectionStateAtomicUnderConcurrentClose(t *testing.T) {
	ld := newTestDispatcher()
	email := userEmail(21)
	ld.UpdateLimits(map[string]int{email: 21}, nil, nil)

	const workers = 16
	const iters = 150
	stop := make(chan struct{})
	var readerWG sync.WaitGroup
	errCh := make(chan string, 1)

	readerWG.Add(1)
	go func() {
		defer readerWG.Done()
		for {
			select {
			case <-stop:
				return
			default:
				ips, conns, total := ld.GetConnectionState()
				if total < 0 {
					select {
					case errCh <- fmt.Sprintf("negative total connCount: %d", total):
					default:
					}
					return
				}
				if conns[21] != total {
					select {
					case errCh <- fmt.Sprintf("torn snapshot: userConns[21]=%d != total=%d", conns[21], total):
					default:
					}
					return
				}
				if conns[21] > 0 && len(ips[21]) == 0 {
					select {
					case errCh <- fmt.Sprintf("torn snapshot: userConns[21]=%d but aliveIPs empty", conns[21]):
					default:
					}
					return
				}
			}
		}
	}()

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ip := fmt.Sprintf("198.51.100.%d", id+1)
			for i := 0; i < iters; i++ {
				if !ld.checkDeviceLimit(email, ip) {
					link := &transport.Link{Reader: nopReader{}, Writer: &noopBufWriter{}}
					ld.trackLink(link, email, ip)
					_ = common.Close(link.Writer)
				}
			}
		}(w)
	}
	wg.Wait()
	close(stop)
	readerWG.Wait()

	select {
	case msg := <-errCh:
		t.Fatal(msg)
	default:
	}

	ips, conns, total := ld.GetConnectionState()
	if len(ips) != 0 || len(conns) != 0 || total != 0 {
		t.Fatalf("state did not drain cleanly: ips=%v conns=%v total=%d", ips, conns, total)
	}
}
