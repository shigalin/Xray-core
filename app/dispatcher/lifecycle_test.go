package dispatcher

import (
	"context"
	"io"
	stdnet "net"
	"runtime"
	"testing"
	"time"

	"github.com/xtls/xray-core/app/outbound"
	"github.com/xtls/xray-core/app/routing"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/pipe"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/common/signal"
	"github.com/xtls/xray-core/proxy"
)

type spliceOutbound struct {
	outbound.Manager
	outbound.Handler
	writer buf.Writer
}

func (o *spliceOutbound) GetDefaultHandler() outbound.Handler { return o }
func (o *spliceOutbound) Tag() string                         { return "splice" }
func (o *spliceOutbound) Dispatch(_ context.Context, link *buf.Link) {
	o.writer = link.Writer
}

func spliceTCPPair(t *testing.T, deadline time.Time) (*stdnet.TCPConn, *stdnet.TCPConn) {
	t.Helper()
	ln, err := stdnet.ListenTCP("tcp4", &stdnet.TCPAddr{IP: stdnet.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	client, err := stdnet.DialTCP("tcp4", nil, ln.Addr().(*stdnet.TCPAddr))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	ln.SetDeadline(deadline)
	dst, err := ln.AcceptTCP()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { dst.Close() })
	client.SetDeadline(deadline)
	dst.SetDeadline(deadline)
	return client, dst
}

func TestCloseWaitsForSpliceAccounting(t *testing.T) {
	pm, sm := downlinkManagers(t)
	out := new(spliceOutbound)
	d := new(DefaultDispatcher)
	d.Init(out, nil, pm, sm, nil)
	defer d.Close()
	ctx := session.ContextWithInbound(t.Context(), &session.Inbound{
		Name: "vless", CanSpliceCopy: 1, User: &protocol.MemoryUser{Email: "user@example.com"},
	})
	ctx = session.ContextWithOutbounds(ctx, []*session.Outbound{{CanSpliceCopy: 1}})
	link := &buf.Link{Reader: stubReader{}, Writer: &stubWriter{}}
	if err := d.DispatchLink(ctx, net.TCPDestination(net.LocalHostIP, 443), link); err != nil {
		t.Fatal(err)
	}
	w, ok := out.writer.(*buf.SizeStatWriter)
	if !ok || w.Splices == nil {
		t.Fatalf("DispatchLink did not attach splice tracking to %T", out.writer)
	}
	counter := sm.GetCounter("user>>>user@example.com>>>traffic>>>downlink")
	if counter == nil {
		t.Fatal("missing user downlink counter")
	}

	deadline := time.Now().Add(5 * time.Second)
	client, dst := spliceTCPPair(t, deadline)
	peer, src := spliceTCPPair(t, deadline)
	const chunk = 1 << 20
	const total = chunk + 37
	splice := runtime.GOOS == "linux" || runtime.GOOS == "android"
	if splice {
		go func() {
			timer := signal.CancelAfterInactivity(ctx, func() {}, time.Minute)
			defer timer.SetTimeout(0)
			proxy.CopyRawConnIfExist(ctx, src, dst, w, timer, nil)
		}()
	} else {
		// Other platforms use buffered copies. Exercise the shutdown barrier directly.
		finish, err := w.Splices.Begin(dst, src)
		if err != nil {
			t.Fatal(err)
		}
		go func() {
			defer finish()
			n, _ := dst.ReadFrom(src)
			w.Counter.Add(n)
		}()
	}
	go peer.Write(make([]byte, total))
	if _, err := io.CopyN(io.Discard, client, total); err != nil {
		t.Fatal(err)
	}
	// Receiving the tail proves the first chunk has already been accounted for.
	if got := counter.Value(); splice && got != chunk {
		t.Fatalf("downlink before close = %d, want %d", got, chunk)
	}
	// Leave the source open. Close must interrupt the copy and count the tail.
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if time.Now().After(deadline) {
		t.Fatal("splice needed the socket deadline to exit")
	}
	if got := counter.Value(); got != total {
		t.Fatalf("downlink at close = %d, want %d", got, total)
	}
	finish, err := w.Splices.Begin(dst, src)
	if finish != nil {
		// An unexpected success must not leave the deferred Close waiting on us.
		finish()
	}
	if err != context.Canceled {
		t.Fatalf("splice after close = %v, want cancellation", err)
	}
}

type testSessionLifecycle struct{ closed int }

func (s *testSessionLifecycle) DownlinkClosed() { s.closed++ }

func TestGetLinkReportsDownlinkCompletionWithoutWrappingReaders(t *testing.T) {
	observer := &testSessionLifecycle{}
	d := &DefaultDispatcher{}
	in, out := d.getLink(routing.ContextWithSessionLifecycle(context.Background(), observer))
	if _, ok := in.Reader.(*pipe.Reader); !ok {
		t.Fatal("inbound pipe reader was replaced")
	}
	if _, ok := out.Reader.(*pipe.Reader); !ok {
		t.Fatal("outbound pipe reader was replaced")
	}
	common.Close(in.Writer)
	if observer.closed != 0 {
		t.Fatal("upload EOF was reported as completed download")
	}
	common.Close(out.Writer)
	common.Interrupt(out.Writer)
	if observer.closed != 1 {
		t.Fatalf("completion notifications = %d, want 1", observer.closed)
	}
}

type testOutboundObserver struct {
	testSessionLifecycle
	returned int
}

func (o *testOutboundObserver) OutboundReturned() { o.returned++ }

type noHandlerManager struct{ outbound.Manager }

func (noHandlerManager) GetDefaultHandler() outbound.Handler { return nil }

func TestRoutedDispatchReportsOutboundReturn(t *testing.T) {
	observer := &testOutboundObserver{}
	ctx := routing.ContextWithSessionLifecycle(context.Background(), observer)
	ctx = session.ContextWithOutbounds(ctx, []*session.Outbound{{}})
	d := &DefaultDispatcher{ohm: noHandlerManager{}}
	_, out := d.getLink(ctx)
	d.routedDispatch(ctx, out, net.TCPDestination(net.LocalHostIP, 80))
	if observer.returned != 1 {
		t.Fatalf("outbound return notifications = %d, want 1", observer.returned)
	}
}
