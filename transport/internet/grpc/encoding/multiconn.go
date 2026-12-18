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
)

type MultiHunkConn interface {
	Context() context.Context
	Send(*MultiHunk) error
	Recv() (*MultiHunk, error)
	SendMsg(m interface{}) error
	RecvMsg(m interface{}) error
}

type MultiHunkReaderWriter struct {
	hc      MultiHunkConn
	cancel  context.CancelFunc
	done    *done.Instance
	writeMu sync.Mutex

	buf [][]byte
}

func NewMultiHunkReadWriter(hc MultiHunkConn, cancel context.CancelFunc) *MultiHunkReaderWriter {
	return &MultiHunkReaderWriter{hc: hc, cancel: cancel, done: done.New()}
}

func NewMultiHunkConn(hc MultiHunkConn, cancel context.CancelFunc, trustedXForwardedFor []string) net.Conn {
	return NewMultiHunkConnWithSocketSettings(hc, cancel, &internet.SocketConfig{TrustedXForwardedFor: trustedXForwardedFor})
}

func NewMultiHunkConnWithSocketSettings(hc MultiHunkConn, cancel context.CancelFunc, socketSettings *internet.SocketConfig) net.Conn {
	return NewMultiHunkConnFromReadWriter(NewMultiHunkReadWriter(hc, cancel), hc, socketSettings)
}

func NewMultiHunkConnFromReadWriter(wrc *MultiHunkReaderWriter, hc MultiHunkConn, socketSettings *internet.SocketConfig) net.Conn {
	rAddr := remoteAddrFromContext(hc.Context(), socketSettings)
	lAddr := localAddrFromContext(hc.Context())
	return cnc.NewConnection(
		cnc.ConnectionInputMulti(wrc),
		cnc.ConnectionOutputMulti(wrc),
		cnc.ConnectionOnClose(wrc),
		cnc.ConnectionRemoteAddr(rAddr),
		cnc.ConnectionLocalAddr(lAddr),
	)
}

func (h *MultiHunkReaderWriter) forceFetch() error {
	hunk, err := h.hc.Recv()
	if err != nil {
		if err == io.EOF {
			return err
		}

		return errors.New("failed to fetch hunk from gRPC tunnel").Base(err)
	}

	h.buf = hunk.Data

	return nil
}

func (h *MultiHunkReaderWriter) ReadMultiBuffer() (buf.MultiBuffer, error) {
	if h.done.Done() {
		return nil, io.EOF
	}

	if err := h.forceFetch(); err != nil {
		return nil, err
	}

	mb := make(buf.MultiBuffer, 0, len(h.buf))
	for _, b := range h.buf {
		if len(b) == 0 {
			continue
		}

		if len(b) == buf.Size {
			mb = append(mb, buf.NewExisted(b))
		} else {
			mb = buf.MergeBytes(mb, b)
		}

	}
	return mb, nil
}

func (h *MultiHunkReaderWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	defer buf.ReleaseMulti(mb)
	h.writeMu.Lock()
	defer h.writeMu.Unlock()
	if h.done.Done() {
		return io.ErrClosedPipe
	}

	hunks := make([][]byte, 0, len(mb))

	for _, b := range mb {
		if b.Len() > 0 {
			hunks = append(hunks, b.Bytes())
		}
	}

	err := h.hc.Send(&MultiHunk{Data: hunks})
	if err != nil {
		return err
	}
	return nil
}

// WaitWriteDone prevents new sends and waits for any in-flight Send to finish
// before the gRPC stream handler returns.
func (h *MultiHunkReaderWriter) WaitWriteDone() {
	_ = h.done.Close()
	finishSend(h.hc.Context(), &h.writeMu)
}

func (h *MultiHunkReaderWriter) Close() error {
	err := h.done.Close()
	if h.cancel != nil {
		h.cancel()
	}
	if sc, match := h.hc.(StreamCloser); match {
		return sc.CloseSend()
	}

	return err
}
