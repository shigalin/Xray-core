package shadowsocks

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xtls/xray-core/app/routing"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/pipe"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
)

type ssUDPTestConn struct {
	reader *pipe.Reader
	writer *pipe.Writer
	closed atomic.Bool
	once   sync.Once
}

func newSSUDPTestConn() *ssUDPTestConn {
	r, w := pipe.New()
	return &ssUDPTestConn{reader: r, writer: w}
}

func (c *ssUDPTestConn) Read(p []byte) (int, error) {
	mb, err := c.reader.ReadMultiBuffer()
	if err != nil {
		return 0, err
	}
	defer buf.ReleaseMulti(mb)
	return mb.Copy(p), nil
}

func (c *ssUDPTestConn) ReadMultiBuffer() (buf.MultiBuffer, error) {
	return c.reader.ReadMultiBuffer()
}

func (c *ssUDPTestConn) Write(p []byte) (int, error) { return len(p), nil }

func (c *ssUDPTestConn) Close() error {
	c.once.Do(func() {
		c.closed.Store(true)
		c.reader.Interrupt()
		c.writer.Interrupt()
	})
	return nil
}

func (c *ssUDPTestConn) LocalAddr() net.Addr {
	return &net.UDPAddr{IP: net.LocalHostIP.IP(), Port: 8388}
}

func (c *ssUDPTestConn) RemoteAddr() net.Addr {
	return &net.UDPAddr{IP: net.LocalHostIP.IP(), Port: 54321}
}
func (c *ssUDPTestConn) SetDeadline(time.Time) error      { return nil }
func (c *ssUDPTestConn) SetReadDeadline(time.Time) error  { return nil }
func (c *ssUDPTestConn) SetWriteDeadline(time.Time) error { return nil }

type ssUDPTestDispatcher struct {
	dispatches atomic.Int32
}

func (d *ssUDPTestDispatcher) Dispatch(_ context.Context, _ net.Destination) (*buf.Link, error) {
	d.dispatches.Add(1)
	r, _ := pipe.New()
	return &buf.Link{Reader: r, Writer: buf.Discard}, nil
}

func (d *ssUDPTestDispatcher) DispatchLink(_ context.Context, _ net.Destination, _ *buf.Link) error {
	return nil
}

var _ routing.Dispatcher = (*ssUDPTestDispatcher)(nil)

func TestHandleUDPPayloadClosesOnUserRemoval(t *testing.T) {
	v := NewValidator(t.Context())
	acc, err := (&Account{
		Password:   "test-password",
		CipherType: CipherType_AES_128_GCM,
	}).AsAccount()
	if err != nil {
		t.Fatal(err)
	}
	user := &protocol.MemoryUser{Email: "alice@example.com", Account: acc}
	if err := v.Add(user); err != nil {
		t.Fatal(err)
	}

	s := &Server{validator: v}
	conn := newSSUDPTestConn()
	disp := &ssUDPTestDispatcher{}

	ctx := session.ContextWithInbound(t.Context(), &session.Inbound{
		Source: net.UDPDestination(net.LocalHostIP, 54321),
	})
	procDone := make(chan error, 1)
	go func() {
		procDone <- s.handleUDPPayload(ctx, conn, disp)
	}()

	req := &protocol.RequestHeader{
		Version: Version,
		Command: protocol.RequestCommandUDP,
		Address: net.LocalHostIP,
		Port:    53,
		User:    user,
	}
	pkt, err := EncodeUDPPacket(req, []byte("hello"))
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.writer.WriteMultiBuffer(buf.MultiBuffer{pkt}); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for disp.dispatches.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if disp.dispatches.Load() != 1 {
		t.Fatalf("expected initial UDP dispatch, got %d", disp.dispatches.Load())
	}

	if err := s.RemoveUser(t.Context(), "alice@example.com"); err != nil {
		t.Fatal(err)
	}

	select {
	case err := <-procDone:
		if err != nil && err != io.EOF {
			t.Fatalf("handleUDPPayload returned unexpected error: %v", err)
		}
	case <-time.After(2 * time.Second):
		_ = conn.Close()
		t.Fatal("handleUDPPayload did not exit after RemoveUser")
	}
	if !conn.closed.Load() {
		t.Fatal("UDP session conn was not closed after RemoveUser")
	}
}
