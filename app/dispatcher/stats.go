package dispatcher

import (
	"context"
	"net"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/features/stats"
)

type SizeStatWriter struct {
	Counter    stats.Counter
	Writer     buf.Writer
	dispatcher *DefaultDispatcher
}

// Splice keeps the final counter update inside the dispatcher's shutdown barrier.
func (w *SizeStatWriter) Splice(dst *net.TCPConn, src net.Conn) (int64, error) {
	if d := w.dispatcher; d != nil && d.spliceCtx != nil {
		d.spliceMu.RLock()
		defer d.spliceMu.RUnlock()
		if err := d.spliceCtx.Err(); err != nil {
			return 0, err
		}
		stop := context.AfterFunc(d.spliceCtx, func() {
			src.Close()
			dst.Close()
		})
		defer stop()
	}
	n, err := dst.ReadFrom(src)
	w.Counter.Add(n)
	return n, err
}

func (w *SizeStatWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	w.Counter.Add(int64(mb.Len()))
	return w.Writer.WriteMultiBuffer(mb)
}

func (w *SizeStatWriter) Close() error {
	return common.Close(w.Writer)
}

func (w *SizeStatWriter) Interrupt() {
	common.Interrupt(w.Writer)
}
