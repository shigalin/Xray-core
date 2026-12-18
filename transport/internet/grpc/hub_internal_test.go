package grpc

import (
	"context"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/transport/internet/grpc/encoding"
	"github.com/xtls/xray-core/transport/internet/stat"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type blockingTunServer struct {
	grpc.ServerStream
	ctx         context.Context
	sending     chan struct{}
	releaseSend chan struct{}
	sendAfter   atomic.Bool
	returned    atomic.Bool
}

func (s *blockingTunServer) Context() context.Context { return s.ctx }

func (s *blockingTunServer) Send(*encoding.Hunk) error {
	if s.returned.Load() {
		s.sendAfter.Store(true)
	}
	select {
	case s.sending <- struct{}{}:
	default:
	}
	<-s.releaseSend
	if s.returned.Load() {
		s.sendAfter.Store(true)
	}
	return nil
}

func (s *blockingTunServer) Recv() (*encoding.Hunk, error) {
	<-s.ctx.Done()
	return nil, io.EOF
}

type blockingTunMultiServer struct {
	grpc.ServerStream
	ctx         context.Context
	sending     chan struct{}
	releaseSend chan struct{}
	sendAfter   atomic.Bool
	returned    atomic.Bool
}

func (s *blockingTunMultiServer) Context() context.Context { return s.ctx }

func (s *blockingTunMultiServer) Send(*encoding.MultiHunk) error {
	if s.returned.Load() {
		s.sendAfter.Store(true)
	}
	select {
	case s.sending <- struct{}{}:
	default:
	}
	<-s.releaseSend
	if s.returned.Load() {
		s.sendAfter.Store(true)
	}
	return nil
}

func (s *blockingTunMultiServer) Recv() (*encoding.MultiHunk, error) {
	<-s.ctx.Done()
	return nil, io.EOF
}

func TestTunWaitsForInFlightSendOnCancel(t *testing.T) {
	t.Run("Tun", func(t *testing.T) {
		lCtx, lCancel := context.WithCancel(t.Context())
		defer lCancel()
		sCtx, sCancel := context.WithCancel(t.Context())
		defer sCancel()

		srv := &blockingTunServer{
			ctx:         sCtx,
			sending:     make(chan struct{}, 1),
			releaseSend: make(chan struct{}),
		}
		writeDone := make(chan error, 1)
		connCh := make(chan stat.Connection, 1)
		ln := Listener{
			ctx: lCtx,
			handler: func(_ context.Context, conn stat.Connection) {
				connCh <- conn
				go func() {
					_, err := conn.Write([]byte("downlink"))
					writeDone <- err
				}()
			},
		}
		tunDone := make(chan error, 1)
		go func() {
			err := ln.Tun(srv)
			srv.returned.Store(true)
			tunDone <- err
		}()

		<-srv.sending
		sCancel()

		select {
		case <-tunDone:
			close(srv.releaseSend)
			t.Fatal("Tun returned while ServerStream.Send was still in flight")
		case <-time.After(100 * time.Millisecond):
		}

		close(srv.releaseSend)
		select {
		case err := <-tunDone:
			if err != nil {
				t.Fatalf("Tun returned error: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Tun did not return after Send finished")
		}
		<-writeDone

		// Any write after Tun returns must not touch ServerStream.Send.
		conn := <-connCh
		if _, err := conn.Write([]byte("late")); err == nil {
			t.Fatal("late Write after Tun returned succeeded")
		}
		if srv.sendAfter.Load() {
			t.Fatal("ServerStream.Send ran after Tun returned")
		}
	})

	t.Run("TunMulti", func(t *testing.T) {
		lCtx, lCancel := context.WithCancel(t.Context())
		defer lCancel()
		sCtx, sCancel := context.WithCancel(t.Context())
		defer sCancel()

		srv := &blockingTunMultiServer{
			ctx:         sCtx,
			sending:     make(chan struct{}, 1),
			releaseSend: make(chan struct{}),
		}
		writeDone := make(chan error, 1)
		connCh := make(chan stat.Connection, 1)
		ln := Listener{
			ctx: lCtx,
			handler: func(_ context.Context, conn stat.Connection) {
				connCh <- conn
				go func() {
					_, err := conn.Write([]byte("downlink"))
					writeDone <- err
				}()
			},
		}
		tunDone := make(chan error, 1)
		go func() {
			err := ln.TunMulti(srv)
			srv.returned.Store(true)
			tunDone <- err
		}()

		<-srv.sending
		sCancel()

		select {
		case <-tunDone:
			close(srv.releaseSend)
			t.Fatal("TunMulti returned while ServerStream.Send was still in flight")
		case <-time.After(100 * time.Millisecond):
		}

		close(srv.releaseSend)
		select {
		case err := <-tunDone:
			if err != nil {
				t.Fatalf("TunMulti returned error: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("TunMulti did not return after Send finished")
		}
		<-writeDone

		conn := <-connCh
		if w, ok := conn.(buf.Writer); ok {
			b := buf.New()
			b.WriteString("late")
			if err := w.WriteMultiBuffer(buf.MultiBuffer{b}); err == nil {
				t.Fatal("late WriteMultiBuffer after TunMulti returned succeeded")
			}
		} else if _, err := conn.Write([]byte("late")); err == nil {
			t.Fatal("late Write after TunMulti returned succeeded")
		}
		if srv.sendAfter.Load() {
			t.Fatal("ServerStream.Send ran after TunMulti returned")
		}
	})
}

// Fill the peer's stream window and grpc-go's write quota before the
// application writes. Closing a tunnel must interrupt Send without closing
// the shared HTTP/2 connection or waiting for the peer to read.
func TestLocalCloseInterruptsFlowControlledSend(t *testing.T) {
	for _, method := range []string{"Tun", "TunMulti"} {
		t.Run(method, func(t *testing.T) {
			ln, err := net.Listen("tcp4", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer ln.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			conns := make(chan stat.Connection, 2)
			returned := make(chan struct{})
			var first atomic.Bool
			srv := grpc.NewServer(grpc.StreamInterceptor(func(s any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, handle grpc.StreamHandler) error {
				if first.CompareAndSwap(false, true) {
					defer close(returned)
					data := make([]byte, 256<<10)
					var msg any = &encoding.Hunk{Data: data}
					if method == "TunMulti" {
						msg = &encoding.MultiHunk{Data: [][]byte{data}}
					}
					if err := stream.SendMsg(msg); err != nil {
						t.Errorf("prime write quota: %v", err)
						return err
					}
				}
				return handle(s, stream)
			}))
			defer srv.Stop()
			encoding.RegisterGRPCServiceServer(srv, &Listener{ctx: ctx, handler: func(_ context.Context, c stat.Connection) {
				conns <- c
			}})
			go srv.Serve(ln)
			cc, err := grpc.NewClient(ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithStaticStreamWindowSize(65535))
			if err != nil {
				t.Fatal(err)
			}
			defer cc.Close()
			client := encoding.NewGRPCServiceClient(cc)
			if method == "Tun" {
				_, err = client.Tun(ctx)
			} else {
				_, err = client.TunMulti(ctx)
			}
			if err != nil {
				t.Fatal(err)
			}
			accept := func() stat.Connection {
				select {
				case c := <-conns:
					return c
				case <-ctx.Done():
					t.Fatal("waiting for server tunnel")
					return nil
				}
			}
			c := accept()
			other, err := client.Tun(ctx)
			if err != nil {
				t.Fatal(err)
			}
			peer := accept()
			defer peer.Close()
			sent := make(chan error, 1)
			go func() { _, err := c.Write([]byte("blocked")); sent <- err }()
			select {
			case err := <-sent:
				t.Fatalf("write did not block on flow control: %v", err)
			case <-time.After(100 * time.Millisecond):
			}
			c.Close()
			select {
			case <-returned:
			case <-time.After(2 * time.Second):
				t.Fatal("server handler blocked after local close")
			}
			select {
			case err := <-sent:
				if err == nil {
					t.Fatal("blocked send succeeded after close")
				}
			case <-ctx.Done():
				t.Fatal("waiting for blocked sender")
			}
			if _, err := peer.Write([]byte("ok")); err != nil {
				t.Fatal(err)
			}
			if msg, err := other.Recv(); err != nil || string(msg.Data) != "ok" {
				t.Fatalf("sibling stream interrupted: %v", err)
			}
		})
	}
}
