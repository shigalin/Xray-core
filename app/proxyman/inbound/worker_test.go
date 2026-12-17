package inbound

import (
	"context"
	"errors"
	"testing"

	"github.com/xtls/xray-core/app/routing"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
)

type rebindingDispatcher struct{ routing.Dispatcher }

func (*rebindingDispatcher) RebindSession(context.Context, *buf.Link) error {
	return nil
}

type wrappedDispatcher struct{ routing.Dispatcher }

func (d wrappedDispatcher) SessionRebinder() routing.SessionRebinder {
	return routing.GetSessionRebinder(d.Dispatcher)
}

func TestInboundDispatcherPreservesOptionalRebind(t *testing.T) {
	if rebinder := routing.GetSessionRebinder(wrappedDispatcher{}); rebinder != nil {
		t.Fatal("dispatcher without session admission must not advertise it")
	}
	sessionDispatcher := &rebindingDispatcher{}
	for _, d := range []routing.Dispatcher{sessionDispatcher, wrappedDispatcher{sessionDispatcher}} {
		if rebinder := routing.GetSessionRebinder(d); rebinder != sessionDispatcher {
			t.Fatalf("%T hid session admission", d)
		}
	}
}

type fakeHub struct {
	stopErr          error
	closed, stopped  bool
	supportsStopping bool
}

func (h *fakeHub) Close() error   { h.closed = true; return nil }
func (h *fakeHub) Addr() net.Addr { return nil }

type stoppableHub struct{ fakeHub }

func (h *stoppableHub) StopAccepting() error { h.stopped = true; return h.stopErr }

func TestStopOrClosePrefersStoppingOverClosing(t *testing.T) {
	stream := &stoppableHub{}
	if err := stopOrClose(stream, stream.Close); err != nil || !stream.stopped || stream.closed {
		t.Fatalf("stream listener: err=%v stopped=%v closed=%v", err, stream.stopped, stream.closed)
	}
	h3 := &stoppableHub{fakeHub: fakeHub{stopErr: errors.New("cannot stop alone")}}
	if err := stopOrClose(h3, h3.Close); err != nil || !h3.closed {
		t.Fatalf("listener unable to stop alone was not closed: err=%v closed=%v", err, h3.closed)
	}
	datagram := &fakeHub{}
	if err := stopOrClose(datagram, datagram.Close); err != nil || !datagram.closed {
		t.Fatalf("listener without StopAccepting was not closed: err=%v closed=%v", err, datagram.closed)
	}
	if err := (&inboundWorker{}).StopAccepting(); err != nil {
		t.Fatalf("worker without hub: %v", err)
	}
}
