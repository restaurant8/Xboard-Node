package singbox

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"strconv"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/sagernet/sing-box/adapter"
	singbuf "github.com/sagernet/sing/common/buf"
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
