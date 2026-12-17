package dispatcher

import (
	"context"
	"io"
	stdnet "net"
	"testing"
	"time"

	"github.com/xtls/xray-core/app/outbound"
	"github.com/xtls/xray-core/app/routing"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/pipe"
	"github.com/xtls/xray-core/common/session"
)

func TestCloseWaitsForSpliceAccounting(t *testing.T) {
	d := new(DefaultDispatcher)
	d.Init(nil, nil, nil, nil, nil)
	defer d.Close()
	ln, err := stdnet.ListenTCP("tcp4", &stdnet.TCPAddr{IP: stdnet.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	client, err := stdnet.DialTCP("tcp4", nil, ln.Addr().(*stdnet.TCPAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	dst, err := ln.AcceptTCP()
	if err != nil {
		t.Fatal(err)
	}
	defer dst.Close()
	src, peer := stdnet.Pipe()
	defer src.Close()
	defer peer.Close()
	deadline := time.Now().Add(3 * time.Second)
	client.SetDeadline(deadline)
	peer.SetDeadline(deadline)
	src.SetDeadline(deadline)
	counter := &testCounter{}
	w := &buf.SizeStatWriter{Counter: counter, Splices: d.splices}
	finish, err := w.Splices.Begin(dst, src)
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		defer finish()
		n, _ := dst.ReadFrom(src)
		w.Counter.Add(n)
	}()
	if _, err := peer.Write([]byte("data")); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(client, make([]byte, 4)); err != nil {
		t.Fatal(err)
	}
	// Keep the source open. Close must wake ReadFrom and wait for its count.
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if time.Now().After(deadline) {
		t.Fatal("splice needed the socket deadline to exit")
	}
	if got := counter.Value(); got != 4 {
		t.Fatalf("downlink at close = %d, want 4", got)
	}
	if _, err := w.Splices.Begin(dst, src); err != context.Canceled {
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
