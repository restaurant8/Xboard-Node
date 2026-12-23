package singbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/include"
	singLog "github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing-vmess/vless"
	singbuf "github.com/sagernet/sing/common/buf"
	singJSON "github.com/sagernet/sing/common/json"
	singM "github.com/sagernet/sing/common/metadata"
	"golang.org/x/time/rate"
)

func TestSingBoxCapabilities(t *testing.T) {
	s := New(config.KernelConfig{Type: "sing-box"})
	caps := s.Capabilities()
	if !caps.PerUserSpeedLimit || !caps.DeviceLimit || !caps.AliveIPTracking || !caps.ForceCloseUser {
		t.Fatalf("unexpected sing-box capabilities: %+v", caps)
	}
	if caps.BuiltInTrafficStats || caps.ForceCloseConnection {
		t.Fatalf("unexpected sing-box capabilities: %+v", caps)
	}
	protocols := s.Protocols()
	found := false
	for _, protocol := range protocols {
		if protocol == "hysteria" {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("Protocols() missing hysteria: %v", protocols)
	}
}

type testConn struct {
	closed bool
	reads  [][]byte
	writes [][]byte
}

func (c *testConn) Read(b []byte) (int, error) {
	if len(c.reads) == 0 {
		return 0, errors.New("eof")
	}
	chunk := c.reads[0]
	c.reads = c.reads[1:]
	n := copy(b, chunk)
	return n, nil
}

func (c *testConn) Write(b []byte) (int, error) {
	cp := append([]byte(nil), b...)
	c.writes = append(c.writes, cp)
	return len(b), nil
}

func (c *testConn) Close() error                     { c.closed = true; return nil }
func (c *testConn) LocalAddr() net.Addr              { return &net.TCPAddr{} }
func (c *testConn) RemoteAddr() net.Addr             { return &net.TCPAddr{} }
func (c *testConn) SetDeadline(time.Time) error      { return nil }
func (c *testConn) SetReadDeadline(time.Time) error  { return nil }
func (c *testConn) SetWriteDeadline(time.Time) error { return nil }

func testInboundContext(uuid, ip string) adapter.InboundContext {
	return adapter.InboundContext{
		User:   uuid,
		Source: singM.Socksaddr{Addr: netip.MustParseAddr(ip)},
	}
}

func TestConnTrackerRoutedConnectionTracksTrafficAndAliveIPs(t *testing.T) {
	tracker := NewConnTracker(0)
	tracker.SetUserMap(map[string]int{"uuid-1": 1})
	base := &testConn{reads: [][]byte{[]byte("hello")}}

	wrapped := tracker.RoutedConnection(context.Background(), base, testInboundContext("uuid-1", "1.1.1.1"), nil, nil)

	buf := make([]byte, 16)
	n, err := wrapped.Read(buf)
	if err != nil {
		t.Fatalf("Read() error = %v", err)
	}
	if n != 5 {
		t.Fatalf("Read() bytes = %d, want 5", n)
	}
	if _, err := wrapped.Write([]byte("bye")); err != nil {
		t.Fatalf("Write() error = %v", err)
	}

	traffic, aliveIPs, userConns, connCount := tracker.GetUserTraffic()
	if got := traffic[1]; got != [2]int64{5, 3} {
		t.Fatalf("traffic[1] = %v, want [5 3]", got)
	}
	if !aliveIPs[1]["1.1.1.1"] {
		t.Fatal("expected alive IP to include source address")
	}
	if userConns[1] != 1 {
		t.Fatalf("userConns[1] = %d, want 1", userConns[1])
	}
	if connCount != 1 {
		t.Fatalf("connCount = %d, want 1", connCount)
	}

	if err := wrapped.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	_, aliveIPs, userConns, connCount = tracker.GetUserTraffic()
	if aliveIPs[1] != nil {
		t.Fatalf("aliveIPs after close = %v, want nil", aliveIPs[1])
	}
	if userConns[1] != 0 {
		t.Fatalf("userConns[1] after close = %d, want 0", userConns[1])
	}
	if connCount != 0 {
		t.Fatalf("connCount after close = %d, want 0", connCount)
	}
}

func TestConnTrackerRoutedConnectionRejectsWhenDeviceLimitExceeded(t *testing.T) {
	tracker := NewConnTracker(0)
	tracker.SetUserMap(map[string]int{"uuid-1": 1})
	tracker.SetDeviceLimitFunc(func(uuid string) (int, bool) {
		if uuid != "uuid-1" {
			return 0, false
		}
		return 1, true
	})

	first := &testConn{}
	wrapped1 := tracker.RoutedConnection(context.Background(), first, testInboundContext("uuid-1", "1.1.1.1"), nil, nil)
	if wrapped1 == first {
		t.Fatal("expected first connection to be wrapped")
	}

	second := &testConn{}
	wrapped2 := tracker.RoutedConnection(context.Background(), second, testInboundContext("uuid-1", "2.2.2.2"), nil, nil)
	if wrapped2 != second {
		t.Fatal("expected rejected connection to be returned unwrapped")
	}
	if !second.closed {
		t.Fatal("expected rejected connection to be closed")
	}
}

func TestConnTrackerCheckDeviceGateMergesFreshGlobalDevices(t *testing.T) {
	tracker := NewConnTracker(0)
	tracker.SetUserMap(map[string]int{"uuid-1": 1})
	us := tracker.users[1]
	us.addConn("1.1.1.1")
	tracker.UpdateGlobalDevices(map[int][]string{1: {"9.9.9.9"}})

	if tracker.checkDeviceGate(us, 1, "2.2.2.2", 2) {
		t.Fatal("expected lexicographically earlier candidate to remain allowed")
	}
	if !tracker.checkDeviceGate(us, 1, "99.99.99.99", 2) {
		t.Fatal("expected merged local+global device state to reject lexicographically later third device")
	}
	if tracker.checkDeviceGate(us, 1, "1.1.1.1", 2) {
		t.Fatal("existing local IP should still be allowed")
	}
	if tracker.checkDeviceGate(us, 1, "9.9.9.9", 2) {
		t.Fatal("existing global IP should still be allowed")
	}
}

func TestConnTrackerCloseByIDClosesTrackedConnection(t *testing.T) {
	tracker := NewConnTracker(0)
	tracker.SetUserMap(map[string]int{"uuid-1": 1})
	base := &testConn{}
	wrapped := tracker.RoutedConnection(context.Background(), base, testInboundContext("uuid-1", "1.1.1.1"), nil, nil)
	tracked, ok := wrapped.(*trackedConn)
	if !ok {
		t.Fatalf("wrapped type = %T, want *trackedConn", wrapped)
	}
	if !tracker.CloseByID(tracked.connID) {
		t.Fatal("CloseByID() = false, want true")
	}
	if !base.closed {
		t.Fatal("expected underlying connection to be closed")
	}
}

func TestTrackedPacketConnUnwrapDirection(t *testing.T) {
	// Reading a packet from the inbound = user upload; writing a packet to the
	// inbound = user download. Regression guard for the previously-swapped
	// UnwrapPacketReader/UnwrapPacketWriter counters.
	tracker := NewConnTracker(0)
	us := &userStats{ips: make(map[string]int)}
	c := &trackedPacketConn{tracker: tracker, us: us, ctx: context.Background()}

	_, readFns := c.UnwrapPacketReader()
	if len(readFns) != 1 {
		t.Fatalf("UnwrapPacketReader funcs = %d, want 1", len(readFns))
	}
	readFns[0](100)
	if got := us.upload.Load(); got != 100 {
		t.Fatalf("after packet read, upload = %d, want 100", got)
	}
	if got := us.download.Load(); got != 0 {
		t.Fatalf("after packet read, download = %d, want 0", got)
	}

	_, writeFns := c.UnwrapPacketWriter()
	if len(writeFns) != 1 {
		t.Fatalf("UnwrapPacketWriter funcs = %d, want 1", len(writeFns))
	}
	writeFns[0](50)
	if got := us.download.Load(); got != 50 {
		t.Fatalf("after packet write, download = %d, want 50", got)
	}
	if got := us.upload.Load(); got != 100 {
		t.Fatalf("upload changed unexpectedly = %d, want 100", got)
	}
}

func TestWaitLimitDoesNotHangWhenAmountExceedsBurst(t *testing.T) {
	// ReserveN with n > burst returns an infinite delay; waitLimit must chunk
	// the amount so it never blocks forever.
	lim := rate.NewLimiter(rate.Limit(1<<30), 64*1024) // 1 GiB/s, 64 KiB burst
	done := make(chan struct{})
	go func() {
		waitLimit(context.Background(), lim, 4<<20) // 4 MiB, far exceeds burst
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("waitLimit hung on an amount larger than the burst")
	}
}

func TestWaitLimitReturnsOnContextCancel(t *testing.T) {
	lim := rate.NewLimiter(rate.Limit(1), 1) // 1 B/s: any real wait is long
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		waitLimit(ctx, lim, 1<<20)
		close(done)
	}()
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("waitLimit did not return promptly after context cancel")
	}
}

func TestWaitLimiterTokensExhaustedZeroRate(t *testing.T) {
	lim := rate.NewLimiter(0, 8)
	if !lim.AllowN(time.Now(), 8) {
		t.Fatal("expected the initial burst to be available")
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- waitLimiterTokens(ctx, lim, 16) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("exhausted zero-rate limiter: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("exhausted zero-rate limiter did not return")
	}
	if tokens := lim.Tokens(); tokens != 0 {
		t.Fatalf("unfulfillable reservation left a balance of %g", tokens)
	}
	cancel()
	if err := waitLimiterTokens(ctx, lim, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled zero-rate wait returned %v", err)
	}
}

func TestTrafficStatsBoundedUnderKeyExplosion(t *testing.T) {
	tracker := NewConnTracker(0)
	tracker.SetTrafficStatsEnabled(true)

	const n = 200000
	var total int64
	for i := 0; i < n; i++ {
		key := trafficStatKey{
			userID:      1,
			sourceIP:    "1.1.1.1",
			destination: "host-" + strconv.Itoa(i) + ".example.com",
			category:    "domain",
		}
		tracker.addTrafficStat(key, 1, 0)
		total++
	}

	retained := 0
	for i := range tracker.trafficStatShards {
		retained += len(tracker.trafficStatShards[i].items)
	}
	if retained >= n {
		t.Fatalf("retained %d keys, expected bounded folding well below %d", retained, n)
	}
	maxExpected := trafficStatShardCount * (maxTrafficStatEntriesPerShard + 1)
	if retained > maxExpected {
		t.Fatalf("retained %d keys exceeds cap %d", retained, maxExpected)
	}

	// Folding into the per-user "other" bucket must preserve totals.
	stats := tracker.FlushTrafficStats()
	var sum int64
	for _, s := range stats {
		sum += s.U
	}
	if sum != total {
		t.Fatalf("flushed upload sum = %d, want %d (folding must preserve totals)", sum, total)
	}
}

func TestConnTrackerRateLimitHonorsContextCancellation(t *testing.T) {
	tracker := NewConnTracker(0)
	tracker.SetUserMap(map[string]int{"uuid-1": 1})
	tracker.SetSpeedLimitFunc(func(uuid string) *rate.Limiter {
		if uuid != "uuid-1" {
			return nil
		}
		return rate.NewLimiter(rate.Limit(1), 1)
	})

	readCtx, cancelRead := context.WithCancel(context.Background())
	readBase := &testConn{reads: [][]byte{[]byte("a"), []byte("a")}}
	readTracked := tracker.RoutedConnection(readCtx, readBase, testInboundContext("uuid-1", "1.1.1.1"), nil, nil).(*trackedConn)
	buf := make([]byte, 8)
	if n, err := readTracked.Read(buf); err != nil || n != 1 {
		t.Fatalf("first Read() = (%d, %v), want (1, nil)", n, err)
	}
	cancelRead()
	if n, err := readTracked.Read(buf); !errors.Is(err, context.Canceled) || n != 1 {
		t.Fatalf("second Read() = (%d, %v), want (1, context canceled)", n, err)
	}

	writeCtx, cancelWrite := context.WithCancel(context.Background())
	writeBase := &testConn{}
	writeTracked := tracker.RoutedConnection(writeCtx, writeBase, testInboundContext("uuid-1", "1.1.1.2"), nil, nil).(*trackedConn)
	if n, err := writeTracked.Write([]byte("a")); err != nil || n != 1 {
		t.Fatalf("first Write() = (%d, %v), want (1, nil)", n, err)
	}
	cancelWrite()
	if n, err := writeTracked.Write([]byte("a")); !errors.Is(err, context.Canceled) || n != 0 {
		t.Fatalf("second Write() = (%d, %v), want (0, context canceled)", n, err)
	}
}

type testPacketConn struct {
	closed bool
}

func (c *testPacketConn) ReadPacket(*singbuf.Buffer) (singM.Socksaddr, error) {
	return singM.Socksaddr{}, errors.New("eof")
}
func (c *testPacketConn) WritePacket(*singbuf.Buffer, singM.Socksaddr) error { return nil }
func (c *testPacketConn) Close() error                                       { c.closed = true; return nil }
func (c *testPacketConn) LocalAddr() net.Addr                                { return &net.UDPAddr{} }
func (c *testPacketConn) SetDeadline(time.Time) error                        { return nil }
func (c *testPacketConn) SetReadDeadline(time.Time) error                    { return nil }
func (c *testPacketConn) SetWriteDeadline(time.Time) error                   { return nil }

func TestConnTrackerNormalizesIPv4MappedIPv6SourceIP(t *testing.T) {
	tracker := NewConnTracker(0)
	tracker.SetUserMap(map[string]int{"uuid-1": 1})
	tracker.SetDeviceLimitFunc(func(uuid string) (int, bool) {
		if uuid == "uuid-1" {
			return 1, true
		}
		return 0, false
	})

	// First TCP connection arrives as IPv4-mapped IPv6.
	c1 := &testConn{}
	w1 := tracker.RoutedConnection(context.Background(), c1, testInboundContext("uuid-1", "::ffff:192.0.2.5"), nil, nil)
	if w1 == c1 || c1.closed {
		t.Fatal("first connection from ::ffff:192.0.2.5 should be admitted")
	}

	// Second TCP connection and a UDP session from plain IPv4 192.0.2.5 must
	// share the exact same canonical IP slot under device_limit=1.
	c2 := &testConn{}
	w2 := tracker.RoutedConnection(context.Background(), c2, testInboundContext("uuid-1", "192.0.2.5"), nil, nil)
	if w2 == c2 || c2.closed {
		t.Fatal("plain IPv4 matching prior mapped IPv6 must not be double-counted")
	}

	p1 := &testPacketConn{}
	wp1 := tracker.RoutedPacketConnection(context.Background(), p1, testInboundContext("uuid-1", "::ffff:192.0.2.5"), nil, nil)
	if wp1 == p1 || p1.closed {
		t.Fatal("UDP session from mapped IPv6 must share the canonical IP slot")
	}

	// A genuinely different IP must be rejected when device_limit=1 is full.
	c3 := &testConn{}
	w3 := tracker.RoutedConnection(context.Background(), c3, testInboundContext("uuid-1", "192.0.2.6"), nil, nil)
	if w3 != c3 || !c3.closed {
		t.Fatal("different IP 192.0.2.6 should be rejected when limit=1 is full")
	}

	_, aliveIPs, userConns, connCount := tracker.GetUserTraffic()
	if len(aliveIPs[1]) != 1 || !aliveIPs[1]["192.0.2.5"] {
		t.Fatalf("aliveIPs[1] = %#v, want canonical {\"192.0.2.5\": true}", aliveIPs[1])
	}
	if userConns[1] != 3 || connCount != 3 {
		t.Fatalf("userConns[1]=%d connCount=%d, want 3/3", userConns[1], connCount)
	}

	// Invalid (zero) source addr must not pollute aliveIPs with "invalid IP".
	c4 := &testConn{}
	w4 := tracker.RoutedConnection(context.Background(), c4, adapter.InboundContext{User: "uuid-1"}, nil, nil)
	_, aliveIPs, _, _ = tracker.GetUserTraffic()
	if len(aliveIPs[1]) != 1 {
		t.Fatalf("invalid source addr polluted aliveIPs: %#v", aliveIPs[1])
	}
	_ = w4.Close()
	_ = w1.Close()
	_ = w2.Close()
	_ = wp1.Close()

	// UpdateGlobalDevices should also unmap IPv4-mapped IPv6 entries.
	tracker.UpdateGlobalDevices(map[int][]string{1: {"::ffff:198.51.100.8"}})
	if tracker.checkDeviceGate(tracker.users[1], 1, "198.51.100.8", 1) {
		t.Fatal("global mapped IPv6 should match canonical IPv4")
	}
}

func TestConnTrackerDirectionalSpeedLimitDoesNotBlockUploadOnDownloadSaturation(t *testing.T) {
	tracker := NewConnTracker(0)
	tracker.SetUserMap(map[string]int{"u": 1})
	up, down := rate.NewLimiter(0.01, 1), rate.NewLimiter(0.01, 1)
	tracker.SetSpeedLimitFunc(func(string) *rate.Limiter { return down })
	tracker.SetDirectionalSpeedLimitFunc(func(string) (*rate.Limiter, *rate.Limiter) { return up, down })
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	base := &testConn{reads: [][]byte{[]byte("u")}}
	conn := tracker.RoutedConnection(ctx, base, testInboundContext("u", "192.0.2.1"), nil, nil)
	defer conn.Close()
	if n, err := conn.Write([]byte("d")); n != 1 || err != nil {
		t.Fatalf("first write = %d, %v", n, err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := conn.Write([]byte("d"))
		done <- err
	}()
	// A negative balance proves the second writer is waiting on a reservation.
	for down.Tokens() >= 0 {
		select {
		case err := <-done:
			t.Fatalf("expected a blocked download, got %v", err)
		case <-ctx.Done():
			t.Fatal("writer did not reserve download capacity")
		case <-time.After(time.Millisecond):
		}
	}
	if n, err := conn.Read(make([]byte, 1)); n != 1 || err != nil || up.Tokens() >= 1 {
		t.Fatalf("upload did not use its own bucket: n=%d err=%v", n, err)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) || len(base.writes) != 1 || down.Tokens() < 0 {
		t.Fatalf("download cancellation did not refund reservation: %v", err)
	}
}

type readablePacketConn struct{ testPacketConn }

func (c *readablePacketConn) ReadPacket(b *singbuf.Buffer) (singM.Socksaddr, error) {
	return singM.Socksaddr{}, b.WriteByte(1)
}

func TestDirectionalPacketAndUnwrapLimits(t *testing.T) {
	tracker := NewConnTracker(0)
	tracker.SetUserMap(map[string]int{"u": 1})
	up, down := rate.NewLimiter(0, 100), rate.NewLimiter(0, 100)
	tracker.SetDirectionalSpeedLimitFunc(func(string) (*rate.Limiter, *rate.Limiter) { return up, down })
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	meta := testInboundContext("u", "192.0.2.1")
	tcp := tracker.RoutedConnection(ctx, &testConn{}, meta, nil, nil).(*trackedConn)
	defer tcp.Close()
	udp := tracker.RoutedPacketConnection(ctx, &readablePacketConn{}, meta, nil, nil).(*trackedPacketConn)
	defer udp.Close()
	b := singbuf.New()
	defer b.Release()
	if _, err := udp.ReadPacket(b); err != nil || up.Tokens() != 99 || down.Tokens() != 100 {
		t.Fatalf("UDP read charged wrong bucket: %v", err)
	}
	if err := udp.WritePacket(b, meta.Source); err != nil || down.Tokens() != 99 {
		t.Fatalf("UDP write charged wrong bucket: %v", err)
	}
	_, read := tcp.UnwrapReader()
	_, write := tcp.UnwrapWriter()
	_, packetRead := udp.UnwrapPacketReader()
	_, packetWrite := udp.UnwrapPacketWriter()
	read[0](2)
	write[0](4)
	packetRead[0](8)
	packetWrite[0](16)
	if up.Tokens() != 89 || down.Tokens() != 79 {
		t.Fatalf("unwrapped balances up=%g down=%g", up.Tokens(), down.Tokens())
	}
}

func TestDeviceGateFastPathsDoNotAllocate(t *testing.T) {
	tracker := NewConnTracker(0)
	us := &userStats{ips: map[string]int{"1.1.1.1": 1}}
	check := func(ip string, limit int) {
		t.Helper()
		allocs := testing.AllocsPerRun(100, func() {
			if tracker.checkDeviceGate(us, 1, ip, limit) {
				t.Fatalf("unexpected rejection for %s", ip)
			}
		})
		if allocs != 0 {
			t.Fatalf("device gate for %s: %g allocations", ip, allocs)
		}
	}
	check("1.1.1.1", 1)
	check("2.2.2.2", 2)
	tracker.UpdateGlobalDevices(map[int][]string{1: {"1.1.1.1", "2.2.2.2"}})
	check("2.2.2.2", 1)
	check("3.3.3.3", 3)
	tracker.globalLastUpdate = time.Now().Add(-2 * time.Minute)
	if !tracker.checkDeviceGate(us, 1, "2.2.2.2", 1) {
		t.Fatal("stale global state allowed a new device")
	}
}

func TestConnTrackerForceCloseRemovesReference(t *testing.T) {
	tracker := NewConnTracker(0)
	tracker.SetUserMap(map[string]int{"u": 1})
	conn := tracker.RoutedConnection(t.Context(), &testConn{}, testInboundContext("u", "192.0.2.1"), nil, nil).(*trackedConn)
	if !tracker.CloseByID(conn.connID) || tracker.CloseByID(conn.connID) || tracker.ActiveCount() != 0 {
		t.Fatal("force-close should release the connection ID and user count")
	}
}

func TestBuildConfig_UnmarshalAllProtocols_V114(t *testing.T) {
	const key = "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE="
	// The decoder handles PEM fields as strings. No TLS listener is started here.
	cert := kernel.TLSCert{CertPEM: []byte("CERT"), KeyPEM: []byte("KEY")}
	for _, tc := range []struct {
		name string
		node model.NodeSpec
	}{
		{"shadowsocks", model.NodeSpec{Protocol: "shadowsocks", Cipher: "aes-128-gcm"}},
		{"shadowsocks-2022", model.NodeSpec{Protocol: "shadowsocks", Cipher: "2022-blake3-aes-128-gcm", ServerKey: "AQEBAQEBAQEBAQEBAQEBAQ=="}},
		{"vmess-ws-tls", model.NodeSpec{Protocol: "vmess", Network: "ws", NetworkSettings: M{"path": "/ws"}, TLS: 1, ServerName: "example.test"}},
		{"vless-vision-reality", model.NodeSpec{Protocol: "vless", Flow: "xtls-rprx-vision", TLS: 2, TLSSettings: M{
			"server_name": "example.test", "dest": "example.test:443", "short_id": "0123abcd", "private_key": key[:43],
		}}},
		{"trojan", model.NodeSpec{Protocol: "trojan", TLS: 1}},
		{"hysteria2", model.NodeSpec{Protocol: "hysteria", Version: 2, Obfs: "salamander", ObfsPassword: "test"}},
		{"hysteria2-name", model.NodeSpec{Protocol: "hysteria2"}},
		{"tuic", model.NodeSpec{Protocol: "tuic", CongestionControl: "bbr"}},
		{"anytls", model.NodeSpec{Protocol: "anytls"}},
		{"mieru", model.NodeSpec{Protocol: "mieru", Transport: "TCP"}},
		{"naive", model.NodeSpec{Protocol: "naive"}},
		{"socks", model.NodeSpec{Protocol: "socks"}},
		{"http", model.NodeSpec{Protocol: "http"}},
		{"wireguard-socks", model.NodeSpec{Protocol: "vless", CustomOutbounds: []model.OutboundConfig{
			{Tag: "wg", Protocol: "wireguard", Settings: M{
				"secret_key": key, "local_address": "192.0.2.1/32",
				"peers": []M{{"public_key": key, "endpoint": "[2001:db8::1]:51820"}},
			}},
			{Tag: "via-wg", Protocol: "socks", ProxyTag: "wg", Settings: M{"server": "192.0.2.10", "server_port": 1080}},
		}, CustomRoutes: []M{{"domain": []string{"example.test"}, "outbound": "wg"}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.node.ServerPort = 8443
			data, err := json.Marshal(buildConfig(config.KernelConfig{LogLevel: "warn"}, &tc.node, testUsers, cert))
			if err != nil {
				t.Fatal(err)
			}
			ctx := include.Context(context.Background())
			opts, err := singJSON.UnmarshalExtendedContext[option.Options](ctx, data)
			if err != nil {
				t.Fatal(err)
			}
			want := tc.node.Protocol
			if want == "hysteria" && tc.node.Version == 2 {
				want = "hysteria2"
			}
			if len(opts.Inbounds) != 1 || opts.Inbounds[0].Type != want || opts.Inbounds[0].Options == nil {
				t.Fatalf("expected one typed %s inbound, got %v", want, opts.Inbounds)
			}
			if tc.name == "wireguard-socks" {
				if len(opts.Endpoints) != 1 || opts.Endpoints[0].Tag != "wg" || opts.Endpoints[0].Type != "wireguard" {
					t.Fatalf("unexpected endpoints: %v", opts.Endpoints)
				}
				for _, out := range opts.Outbounds {
					if out.Tag == "via-wg" && out.Options.(*option.SOCKSOutboundOptions).Detour == "wg" {
						return
					}
				}
				t.Fatal("SOCKS detour was lost in the real decoder")
			}
		})
	}
}

func TestSingBoxInstance_LiveHotSwapAndProxyProtocol(t *testing.T) {
	// Only the loopback echo target is exempt from the normal private-IP block.
	echo, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer echo.Close()
	go func() {
		for {
			conn, err := echo.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				_, _ = io.Copy(conn, conn)
			}()
		}
	}()
	reservation, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	listen := reservation.Addr().String()
	node := &model.NodeSpec{
		Protocol: "vless", ListenIP: "127.0.0.1", ServerPort: reservation.Addr().(*net.TCPAddr).Port,
		CustomRoutes: []M{{"ip_cidr": []string{"127.0.0.1/32"}, "port": echo.Addr().(*net.TCPAddr).Port, "outbound": "direct"}},
	}
	reservation.Close()
	s := New(config.KernelConfig{Type: "singbox", LogLevel: "error", ConfigDir: t.TempDir()})
	u1, u2 := testUsers[0], testUsers[1]
	if err := s.Start(node, []model.UserSpec{u1}, kernel.TLSCert{}); err != nil {
		t.Fatal(err)
	}
	defer func() {
		stopped := make(chan struct{})
		go func() { s.Stop(); close(stopped) }()
		select {
		case <-stopped:
			if s.IsRunning() {
				t.Error("still running after Stop")
			}
		case <-time.After(3 * time.Second):
			t.Error("Stop did not release the listener in time")
		}
	}()
	original, ok := s.box.Inbound().Get("vless-in")
	if !ok || !s.IsRunning() {
		t.Fatal("missing live inbound")
	}
	checkListener := func() {
		t.Helper()
		current, ok := s.box.Inbound().Get("vless-in")
		if !ok || current != original || !s.IsRunning() {
			t.Fatal("user or rule update replaced the listener")
		}
	}
	dial := func(header string) net.Conn {
		t.Helper()
		raw, err := net.DialTimeout("tcp4", listen, 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		raw.SetDeadline(time.Now().Add(3 * time.Second))
		if header != "" {
			if _, err := io.WriteString(raw, header); err != nil {
				raw.Close()
				t.Fatal(err)
			}
		}
		return raw
	}
	open := func(user model.UserSpec, header string) net.Conn {
		t.Helper()
		client, err := vless.NewClient(user.UUID, "", singLog.NewNOPFactory().Logger())
		if err != nil {
			t.Fatal(err)
		}
		raw := dial(header)
		stream, err := client.DialConn(raw, singM.SocksaddrFromNet(echo.Addr()))
		if err != nil {
			raw.Close()
			t.Fatal(err)
		}
		return stream
	}
	exchange := func(stream net.Conn) error {
		stream.SetDeadline(time.Now().Add(3 * time.Second))
		const request = "hello"
		if _, err := io.WriteString(stream, request); err != nil {
			return err
		}
		var response [len(request)]byte
		if _, err := io.ReadFull(stream, response[:]); err != nil {
			return err
		}
		if string(response[:]) != request {
			return fmt.Errorf("unexpected echo %q", response)
		}
		return nil
	}

	first := open(u1, "")
	defer first.Close()
	if err := exchange(first); err != nil {
		t.Fatal(err)
	}
	if n, err := s.AddUsers([]model.UserSpec{u2}); err != nil || n != 1 {
		t.Fatalf("AddUsers = %d, %v", n, err)
	}
	checkListener()
	if err := exchange(first); err != nil {
		t.Fatalf("original stream after add: %v", err)
	}
	first.Close()

	// Leave a partial header outstanding. A synchronous Accept loop would
	// delay all following connections until its five-second header timeout.
	slow := dial("PRO")
	defer slow.Close()
	viaRelay := open(u2, "PROXY TCP4 203.0.113.88 127.0.0.1 2222 443\r\n")
	defer viaRelay.Close()
	if err := exchange(viaRelay); err != nil {
		t.Fatalf("proxied connection: %v", err)
	}
	if n, err := s.RemoveUsers([]model.UserSpec{u1}); err != nil || n != 1 {
		t.Fatalf("RemoveUsers = %d, %v", n, err)
	}
	checkListener()
	if err := exchange(viaRelay); err != nil {
		t.Fatalf("retained stream after removal: %v", err)
	}
	removed := open(u1, "")
	defer removed.Close()
	if err := exchange(removed); err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("removed user was not promptly rejected: %v", err)
	}
	// A failed reload must leave the old routing table in place. Follow it
	// with a valid rule change, verifying neither path replaces the inbound.
	updated := *node
	updated.CustomRoutes = []M{{"domain": []string{"example.test"}, "outbound": "missing"}}
	if err := s.Reload(&updated, []model.UserSpec{u2}, kernel.TLSCert{}); err == nil {
		t.Fatal("accepted a route to an unknown outbound")
	}
	checkListener()
	afterFailure := open(u2, "")
	defer afterFailure.Close()
	if err := exchange(afterFailure); err != nil {
		t.Fatalf("old routing after failed reload: %v", err)
	}
	afterFailure.Close()
	updated.CustomRoutes = append([]M{{"domain": []string{"example.test"}, "outbound": "block"}}, node.CustomRoutes...)
	before := len(s.box.Router().Rules())
	if err := s.Reload(&updated, []model.UserSpec{u2}, kernel.TLSCert{}); err != nil {
		t.Fatal(err)
	}
	if len(s.box.Router().Rules()) != before+1 {
		t.Fatal("new rule was not installed")
	}
	checkListener()
	direct := open(u2, "")
	defer direct.Close()
	if err := exchange(direct); err != nil {
		t.Fatalf("direct connection: %v", err)
	}
	if err := exchange(viaRelay); err != nil {
		t.Fatalf("retained stream after route reload: %v", err)
	}
	traffic, ips, _, _, err := s.GetUserTraffic(t.Context())
	if err != nil || !ips[u2.ID]["203.0.113.88"] || !ips[u2.ID]["127.0.0.1"] || traffic[u2.ID][0] == 0 || traffic[u2.ID][1] == 0 {
		t.Fatalf("unexpected source addresses or byte counts: ips=%v traffic=%v err=%v", ips, traffic, err)
	}
}

func TestSingBoxInstance_InvalidUserUpdatePreservesInbound(t *testing.T) {
	node := &model.NodeSpec{Protocol: "trojan", ListenIP: "127.0.0.1"}
	s := New(config.KernelConfig{Type: "singbox", LogLevel: "error", ConfigDir: t.TempDir()})
	if err := s.Start(node, testUsers[:1], kernel.TLSCert{}); err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	original, ok := s.box.Inbound().Get("trojan-in")
	if !ok {
		t.Fatal("missing initial inbound")
	}
	duplicate := testUsers[0]
	duplicate.ID = testUsers[1].ID
	if n, err := s.AddUsers([]model.UserSpec{duplicate}); err == nil || n != 0 {
		t.Fatalf("duplicate password: added=%d err=%v", n, err)
	}
	if current, ok := s.box.Inbound().Get("trojan-in"); !ok || current != original || len(s.users) != 1 {
		t.Fatal("invalid table replaced the original credentials or listener")
	}
	if n, err := s.AddUsers(testUsers[1:]); err != nil || n != 1 {
		t.Fatalf("valid update after rejected table: added=%d err=%v", n, err)
	}
}

func TestSingBoxInstance_UserUpdatesKeepListeners(t *testing.T) {
	for _, node := range []model.NodeSpec{
		{Protocol: "shadowsocks", Cipher: "aes-128-gcm"},
		{Protocol: "shadowsocks", Cipher: "2022-blake3-aes-128-gcm", ServerKey: "AQEBAQEBAQEBAQEBAQEBAQ=="},
		{Protocol: "vmess"},
		{Protocol: "socks"},
		{Protocol: "http"},
		{Protocol: "mieru", Transport: "TCP"},
	} {
		t.Run(node.Protocol+node.Cipher, func(t *testing.T) {
			node.ListenIP = "127.0.0.1"
			// Mieru requires a nonzero port. Other listeners can bind port 0 directly.
			if node.Protocol == "mieru" {
				reservation, err := net.Listen("tcp4", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				node.ServerPort = reservation.Addr().(*net.TCPAddr).Port
				reservation.Close()
			}
			s := New(config.KernelConfig{Type: "singbox", LogLevel: "error", ConfigDir: t.TempDir()})
			if err := s.Start(&node, testUsers[:1], kernel.TLSCert{}); err != nil {
				t.Fatal(err)
			}
			defer s.Stop()
			tag := node.Protocol + "-in"
			original, ok := s.box.Inbound().Get(tag)
			if !ok {
				t.Fatal("missing initial inbound")
			}
			for _, users := range [][]model.UserSpec{testUsers, testUsers[1:], nil, testUsers[:1]} {
				if _, _, err := s.UpdateUsers(users); err != nil {
					t.Fatal(err)
				}
				if current, ok := s.box.Inbound().Get(tag); !ok || current != original {
					t.Fatalf("listener replaced with %d users", len(users))
				}
			}
		})
	}
}
