package routing_test

import (
	"context"
	"io"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/app/routing"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/pipe"
	"github.com/xtls/xray-core/common/protocol/udp"
)

type testUDPDispatcher struct {
	OnDispatch func(ctx context.Context, dest net.Destination) (*buf.Link, error)
}

func (d *testUDPDispatcher) Dispatch(ctx context.Context, dest net.Destination) (*buf.Link, error) {
	return d.OnDispatch(ctx, dest)
}

func (d *testUDPDispatcher) DispatchLink(ctx context.Context, destination net.Destination, outbound *buf.Link) error {
	return nil
}

func (d *testUDPDispatcher) Start() error {
	return nil
}

func (d *testUDPDispatcher) Close() error {
	return nil
}

func TestSameDestinationDispatching(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	uplinkReader, uplinkWriter := pipe.New(pipe.WithSizeLimit(1024))
	downlinkReader, downlinkWriter := pipe.New(pipe.WithSizeLimit(1024))

	go func() {
		for {
			data, err := uplinkReader.ReadMultiBuffer()
			if err != nil {
				break
			}
			err = downlinkWriter.WriteMultiBuffer(data)
			common.Must(err)
		}
	}()

	var count uint32
	td := &testUDPDispatcher{
		OnDispatch: func(ctx context.Context, dest net.Destination) (*buf.Link, error) {
			atomic.AddUint32(&count, 1)
			return &buf.Link{Reader: downlinkReader, Writer: uplinkWriter}, nil
		},
	}
	dest := net.UDPDestination(net.LocalHostIP, 53)

	var msgCount uint32
	dispatcher := routing.NewUDPDispatcher(td, func(ctx context.Context, packet *udp.Packet) {
		packet.Payload.Release()
		atomic.AddUint32(&msgCount, 1)
	})
	defer dispatcher.Close()

	for i := 0; i < 6; i++ {
		b := buf.New()
		b.WriteString("abcd")
		_ = dispatcher.Dispatch(ctx, dest, b)
	}

	time.Sleep(time.Second)
	cancel()

	if count != 1 {
		t.Error("count: ", count)
	}
	if v := atomic.LoadUint32(&msgCount); v != 6 {
		t.Error("msgCount: ", v)
	}
}

func TestUDPDispatcherCloseReleasesRemainingBatch(t *testing.T) {
	// Keep separate references: ReleaseMulti also clears the batch's slice entries.
	first, second, third := buf.New(), buf.New(), buf.New()
	defer first.Release()
	defer second.Release()
	defer third.Release()
	reader, writer := pipe.New()
	batch := buf.MultiBuffer{first, second, third}
	for _, b := range batch {
		b.WriteString("reply")
	}
	if err := writer.WriteMultiBuffer(batch); err != nil {
		t.Fatal(err)
	}
	writer.Close()
	td := &testUDPDispatcher{OnDispatch: func(context.Context, net.Destination) (*buf.Link, error) {
		return &buf.Link{Reader: reader, Writer: buf.Discard}, nil
	}}
	ended := make(chan struct{})
	var delivered int
	var d *routing.UDPDispatcher
	d = routing.NewSingleLinkUDPDispatcher(td, func(_ context.Context, packet *udp.Packet) {
		delivered++
		if packet.Payload != first {
			t.Error("unexpected packet after close")
		}
		d.Close()
	}, func() { close(ended) })
	defer d.Close()
	if err := d.Dispatch(t.Context(), net.UDPDestination(net.LocalHostIP, 9), buf.FromBytes([]byte("ping"))); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ended:
	case <-time.After(2 * time.Second):
		t.Fatal("UDP response loop did not finish after close")
	}
	if delivered != 1 || string(first.Bytes()) != "reply" {
		t.Fatalf("expected one intact caller-owned packet, got %d deliveries and %q", delivered, first.Bytes())
	}
	if second.Cap() != 0 || third.Cap() != 0 {
		t.Fatalf("undelivered buffers still allocated: capacities %d, %d", second.Cap(), third.Cap())
	}
}

func TestUDPLinkLifetime(t *testing.T) {
	// Start the asynchronous process logger outside the virtual clock.
	errors.LogDebug(t.Context(), "testing UDP link lifetime")
	for _, mode := range []string{"single", "singleWithoutHook", "reusable"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls int
				var linkCtx context.Context
				td := &testUDPDispatcher{OnDispatch: func(ctx context.Context, dest net.Destination) (*buf.Link, error) {
					calls++
					linkCtx = ctx
					r, _ := pipe.New()
					return &buf.Link{Reader: r, Writer: buf.Discard}, nil
				}}
				ended := make(chan struct{}, 2)
				var d *routing.UDPDispatcher
				switch mode {
				case "single":
					d = routing.NewSingleLinkUDPDispatcher(td, nil, func() { ended <- struct{}{} })
				case "singleWithoutHook":
					d = routing.NewSingleLinkUDPDispatcher(td, nil, nil)
				case "reusable":
					d = routing.NewUDPDispatcher(td, nil)
				}
				defer d.Close()
				send := func() error {
					return d.Dispatch(t.Context(), net.UDPDestination(net.LocalHostIP, 9), buf.FromBytes([]byte("ping")))
				}
				if err := send(); err != nil {
					t.Fatal(err)
				}
				firstCtx := linkCtx
				const interval = 28 * time.Second
				wantCalls := 1
				for elapsed := interval; elapsed <= 5*interval; elapsed += interval {
					time.Sleep(interval)
					if err := send(); err != nil {
						t.Fatalf("upload interrupted: %v", err)
					}
					// Only the reusable link expires at 60s and reopens at 84s.
					if mode == "reusable" && elapsed > time.Minute {
						wantCalls = 2
						if firstCtx.Err() == nil {
							t.Fatal("upload alone kept the reusable link alive")
						}
					}
					if calls != wantCalls || linkCtx.Err() != nil {
						t.Fatalf("at %v: dispatches=%d, want %d, link error=%v", elapsed, calls, wantCalls, linkCtx.Err())
					}
				}
				// With no more traffic even a single-link dispatcher must expire.
				time.Sleep(2*time.Minute + time.Second)
				synctest.Wait()
				if linkCtx.Err() == nil {
					t.Fatal("idle link still open")
				}
				if mode == "single" && len(ended) != 1 {
					t.Fatalf("end notifications = %d, want 1", len(ended))
				}
				err := send()
				if mode == "reusable" {
					if err != nil || calls != wantCalls+1 {
						t.Fatalf("reopen: dispatches=%d err=%v", calls, err)
					}
				} else if err != io.ErrClosedPipe || calls != 1 {
					t.Fatalf("late packet: dispatches=%d err=%v", calls, err)
				}
			})
		})
	}
}
