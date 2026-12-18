package encoding

import (
	"context"
	"io"
	"sync"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/net/cnc"
	"github.com/xtls/xray-core/common/signal/done"
	"github.com/xtls/xray-core/transport/internet"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type HunkConn interface {
	Context() context.Context
	Send(*Hunk) error
	Recv() (*Hunk, error)
	SendMsg(m interface{}) error
	RecvMsg(m interface{}) error
}

type StreamCloser interface {
	CloseSend() error
}

type HunkReaderWriter struct {
	hc      HunkConn
	cancel  context.CancelFunc
	done    *done.Instance
	writeMu sync.Mutex

	buf   []byte
	index int
}

func NewHunkReadWriter(hc HunkConn, cancel context.CancelFunc) *HunkReaderWriter {
	return &HunkReaderWriter{hc: hc, cancel: cancel, done: done.New()}
}

func NewHunkConn(hc HunkConn, cancel context.CancelFunc, trustedXForwardedFor []string) net.Conn {
	return NewHunkConnWithSocketSettings(hc, cancel, &internet.SocketConfig{TrustedXForwardedFor: trustedXForwardedFor})
}

func NewHunkConnWithSocketSettings(hc HunkConn, cancel context.CancelFunc, socketSettings *internet.SocketConfig) net.Conn {
	return NewHunkConnFromReadWriter(NewHunkReadWriter(hc, cancel), hc, socketSettings)
}

func NewHunkConnFromReadWriter(wrc *HunkReaderWriter, hc HunkConn, socketSettings *internet.SocketConfig) net.Conn {
	rAddr := remoteAddrFromContext(hc.Context(), socketSettings)
	lAddr := localAddrFromContext(hc.Context())
	return cnc.NewConnection(
		cnc.ConnectionInput(wrc),
		cnc.ConnectionOutput(wrc),
		cnc.ConnectionOnClose(wrc),
		cnc.ConnectionRemoteAddr(rAddr),
		cnc.ConnectionLocalAddr(lAddr),
	)
}

func (h *HunkReaderWriter) forceFetch() error {
	hunk, err := h.hc.Recv()
	if err != nil {
		if err == io.EOF {
			return err
		}

		return errors.New("failed to fetch hunk from gRPC tunnel").Base(err)
	}

	h.buf = hunk.Data
	h.index = 0

	return nil
}

func (h *HunkReaderWriter) Read(buf []byte) (int, error) {
	if h.done.Done() {
		return 0, io.EOF
	}

	if h.index >= len(h.buf) {
		if err := h.forceFetch(); err != nil {
			return 0, err
		}
	}
	n := copy(buf, h.buf[h.index:])
	h.index += n

	return n, nil
}

func (h *HunkReaderWriter) ReadMultiBuffer() (buf.MultiBuffer, error) {
	if h.done.Done() {
		return nil, io.EOF
	}
	if h.index >= len(h.buf) {
		if err := h.forceFetch(); err != nil {
			return nil, err
		}
	}

	if len(h.buf) == buf.Size {
		b := h.buf
		h.index = len(h.buf)
		return buf.MultiBuffer{buf.NewExisted(b)}, nil
	}

	b := buf.New()
	_, err := b.ReadFrom(h)
	if err != nil {
		return nil, err
	}
	return buf.MultiBuffer{b}, nil
}

func (h *HunkReaderWriter) Write(buf []byte) (int, error) {
	h.writeMu.Lock()
	defer h.writeMu.Unlock()
	if h.done.Done() {
		return 0, io.ErrClosedPipe
	}

	err := h.hc.Send(&Hunk{Data: buf[:]})
	if err != nil {
		return 0, errors.New("failed to send data over gRPC tunnel").Base(err)
	}
	return len(buf), nil
}

// WaitWriteDone prevents new sends and waits for any in-flight Send to finish
// before the gRPC stream handler returns.
func (h *HunkReaderWriter) WaitWriteDone() {
	_ = h.done.Close()
	finishSend(h.hc.Context(), &h.writeMu)
}

// grpc-go v1.86.0: Send may be waiting for write quota on the RPC
// context, not our child tunnel context. On local close publish the
// handler's normal final status before joining that send. The transport's
// finishStream cancels just this RPC and ignores a repeated final status
// (internal/transport/http2_server.go). Never close the shared socket.
func finishSend(ctx context.Context, mu *sync.Mutex) {
	if !mu.TryLock() {
		if ctx.Err() == nil {
			if stream, ok := grpc.ServerTransportStreamFromContext(ctx).(interface {
				WriteStatus(*status.Status) error
			}); ok {
				_ = stream.WriteStatus(status.New(codes.OK, ""))
			}
		}
		mu.Lock()
	}
	mu.Unlock()
}

func (h *HunkReaderWriter) Close() error {
	err := h.done.Close()
	if h.cancel != nil {
		h.cancel()
	}
	if sc, match := h.hc.(StreamCloser); match {
		return sc.CloseSend()
	}

	return err
}
