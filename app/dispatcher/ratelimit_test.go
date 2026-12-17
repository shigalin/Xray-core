package dispatcher

import (
	"context"
	"testing"
	"time"

	"github.com/xtls/xray-core/app/policy"
	"github.com/xtls/xray-core/app/stats"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"golang.org/x/time/rate"
)

type stubWriter struct{ calls int }

func (w *stubWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	w.calls++
	buf.ReleaseMulti(mb)
	return nil
}
func (w *stubWriter) Close() error { return nil }
func (w *stubWriter) Interrupt()   {}

type stubReader struct{}

func (stubReader) ReadMultiBuffer() (buf.MultiBuffer, error) { return nil, nil }
func (stubReader) Interrupt()                                {}

func TestApplyBandwidthLimitWrapsWriterOnly(t *testing.T) {
	bm := new(policy.Bandwidth)
	bm.SetUserLimit("user@example.com", 1024)
	writer := &stubWriter{}
	reader := stubReader{}
	user := &protocol.MemoryUser{Email: "user@example.com"}
	wrapped := applyBandwidthLimit(context.Background(), writer, bm, user)
	if _, ok := wrapped.(*RateLimitWriter); !ok {
		t.Fatal("expected writer to be wrapped by RateLimitWriter")
	}
	if _, ok := any(reader).(stubReader); !ok {
		t.Fatal("reader type unexpectedly changed")
	}
}

func TestWrapLinkUsesBandwidthPolicy(t *testing.T) {
	pm, sm := new(policy.Instance), new(stats.Instance)
	bm := &pm.Bandwidth
	bm.SetUserLimit("user@example.com", 1024)
	ctx := context.Background()
	ctx = session.ContextWithInbound(ctx, &session.Inbound{User: &protocol.MemoryUser{Email: "user@example.com"}, Source: net.TCPDestination(net.IPAddress([]byte{127, 0, 0, 1}), 1234)})
	link := &buf.Link{Reader: &buf.TimeoutWrapperReader{Reader: stubReader{}}, Writer: &stubWriter{}}
	_ = WrapLink(ctx, pm, sm, link)
	if _, ok := link.Writer.(*RateLimitWriter); !ok {
		t.Fatal("expected WrapLink to wrap writer with bandwidth limiter")
	}
	if _, ok := link.Reader.(*buf.TimeoutWrapperReader); !ok {
		t.Fatal("expected reader wrapper to remain TimeoutWrapperReader")
	}
}

func TestRateLimitWriterRespectsCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	w := &RateLimitWriter{
		Writer:  &stubWriter{},
		Limiter: rate.NewLimiter(1, 1),
		Context: ctx,
	}
	b := buf.New()
	b.Extend(2)
	if err := w.WriteMultiBuffer(buf.MultiBuffer{b}); err == nil {
		t.Fatal("expected canceled context to abort wait")
	}
}

type testCounter struct{ v int64 }

func (c *testCounter) Value() int64      { return c.v }
func (c *testCounter) Set(v int64) int64 { old := c.v; c.v = v; return old }
func (c *testCounter) Add(v int64) int64 { old := c.v; c.v += v; return old }

func downlinkManagers(t *testing.T) (*policy.Instance, *stats.Instance) {
	t.Helper()
	pm, err := policy.New(context.Background(), &policy.Config{Level: map[uint32]*policy.Policy{0: {Stats: &policy.Policy_Stats{UserDownlink: true}}}})
	if err != nil {
		t.Fatal(err)
	}
	sm, err := stats.NewManager(context.Background(), &stats.Config{})
	if err != nil {
		t.Fatal(err)
	}
	return pm, sm
}

// Splice copy counts user traffic only when the link writer itself is a
// SizeStatWriter, so the bandwidth limiter must sit inside it.
func TestWrapLinkKeepsStatsWriterOutermost(t *testing.T) {
	pm, sm := downlinkManagers(t)
	bm := &pm.Bandwidth
	bm.SetUserLimit("user@example.com", 1024)
	ctx := context.Background()
	for _, tt := range []struct {
		inbound session.Inbound
		want    int32
	}{
		{session.Inbound{CanSpliceCopy: 2}, 3},
		{session.Inbound{Name: "vless", CanSpliceCopy: 2}, 2},
		{session.Inbound{Name: "vless", CanSpliceCopy: 3}, 3},
	} {
		inbound := &tt.inbound
		inbound.User = &protocol.MemoryUser{Email: "user@example.com"}
		link := &buf.Link{Reader: stubReader{}, Writer: &stubWriter{}}
		WrapLink(session.ContextWithInbound(ctx, inbound), pm, sm, link)
		if inbound.CanSpliceCopy != tt.want {
			t.Fatalf("%q CanSpliceCopy = %d, want %d", inbound.Name, inbound.CanSpliceCopy, tt.want)
		}
		if tt.want == 2 && !inbound.SpliceSingleOutbound {
			t.Fatal("limited Vision must not splice past the outer link of a proxy chain")
		}
		stat, ok := link.Writer.(*buf.SizeStatWriter)
		if !ok {
			t.Fatalf("outermost writer = %T, want *buf.SizeStatWriter", link.Writer)
		}
		if _, ok := stat.Writer.(*RateLimitWriter); !ok {
			t.Fatalf("writer inside stats = %T, want *RateLimitWriter", stat.Writer)
		}
	}
}

func TestWrapLinkKeepsSpliceForUnlimitedUser(t *testing.T) {
	pm, sm := downlinkManagers(t)
	ctx := context.Background()
	inbound := &session.Inbound{User: &protocol.MemoryUser{Email: "user@example.com"}, Source: net.TCPDestination(net.IPAddress([]byte{127, 0, 0, 1}), 1234), CanSpliceCopy: 2}
	ctx = session.ContextWithInbound(ctx, inbound)
	link := &buf.Link{Reader: stubReader{}, Writer: &stubWriter{}}
	_ = WrapLink(ctx, pm, sm, link)
	if inbound.SpliceSingleOutbound {
		t.Fatal("unexpected splice restriction for an unlimited user")
	}
	if inbound.CanSpliceCopy != 2 {
		t.Fatalf("unlimited user CanSpliceCopy = %d, want 2", inbound.CanSpliceCopy)
	}
}

type nativeStubReader struct{ stubReader }

func (nativeStubReader) SetUplinkPolicy(stats.Counter, func(context.Context, int) error) {}

func (nativeStubReader) ReadMultiBufferTimeout(time.Duration) (buf.MultiBuffer, error) {
	return nil, buf.ErrReadTimeout
}

func TestWrapMuxLinkDoesNotCountDownlinkRejectedByLimiter(t *testing.T) {
	pm, sm := downlinkManagers(t)
	bm := &pm.Bandwidth
	lim := rate.NewLimiter(100_000, 0)
	bm.SetUserLimiter("user@example.com", lim)
	ctx := context.Background()
	inbound := &session.Inbound{Name: "vless", User: &protocol.MemoryUser{Email: "user@example.com"}, CanSpliceCopy: 2}
	ctx = session.ContextWithInbound(ctx, inbound)
	counter, err := sm.GetOrRegisterCounter("user>>>user@example.com>>>traffic>>>downlink")
	if err != nil {
		t.Fatal(err)
	}
	writer := &stubWriter{}
	link := WrapLink(ctx, pm, sm,
		&buf.Link{Reader: nativeStubReader{}, Writer: writer})
	if inbound.CanSpliceCopy != 3 {
		t.Fatalf("limited VLESS Mux CanSpliceCopy = %d, want 3", inbound.CanSpliceCopy)
	}
	if err := link.Writer.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte("1234"))}); err == nil {
		t.Fatal("expected batch with zero burst to be rejected")
	}
	lim.SetBurst(4)
	if err := link.Writer.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte("1234"))}); err != nil {
		t.Fatal(err)
	}
	if counter.Value() != 4 || writer.calls != 1 {
		t.Fatalf("charge=%d writes=%d, want 4 and 1", counter.Value(), writer.calls)
	}
}

func TestRateLimitWriterSplitsOversizedBatchAcrossBurst(t *testing.T) {
	pm, sm := downlinkManagers(t)
	bm := &pm.Bandwidth
	bm.SetUserLimiter("user@example.com", rate.NewLimiter(100_000, 4))
	ctx := context.Background()
	ctx = session.ContextWithInbound(ctx, &session.Inbound{User: &protocol.MemoryUser{Email: "user@example.com"}})
	counter, err := sm.GetOrRegisterCounter("user>>>user@example.com>>>traffic>>>downlink")
	if err != nil {
		t.Fatal(err)
	}
	writer := &stubWriter{}
	link := WrapLink(ctx, pm, sm,
		&buf.Link{Reader: nativeStubReader{}, Writer: writer})
	if err := link.Writer.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte("0123456789"))}); err != nil {
		t.Fatalf("WriteMultiBuffer(len > burst) failed: %v", err)
	}
	if counter.Value() != 10 || writer.calls != 1 {
		t.Fatalf("charge=%d writes=%d, want 10 and 1", counter.Value(), writer.calls)
	}
}

func TestWrapTimeoutOnlyMuxLinkSurvivesOuterContextAndStopsOnClose(t *testing.T) {
	pm, sm := downlinkManagers(t)
	bm := &pm.Bandwidth
	lim := rate.NewLimiter(1, 4)
	bm.SetUserLimiter("user@example.com", lim)
	baseCtx := context.Background()
	baseCtx = session.ContextWithInbound(baseCtx, &session.Inbound{User: &protocol.MemoryUser{Email: "user@example.com"}})
	outerCtx, outerCancel := context.WithCancel(baseCtx)
	ctx := session.ContextWithTimeoutOnly(outerCtx, true)
	writer := &stubWriter{}
	link := WrapLink(ctx, pm, sm,
		&buf.Link{Reader: nativeStubReader{}, Writer: writer})

	outerCancel()
	if err := link.Writer.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte("1234"))}); err != nil {
		t.Fatalf("TimeoutOnly downlink failed after outer Mux context ended: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		done <- link.Writer.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte("1234"))})
	}()
	time.Sleep(15 * time.Millisecond)
	link.Writer.(*RateLimitWriter).Interrupt()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("interrupted writer still completed throttled write")
		}
	case <-time.After(time.Second):
		t.Fatal("Interrupt did not unblock RateLimitWriter wait")
	}
}
