package buf

import (
	"context"
	"net"
	"sync"

	"github.com/xtls/xray-core/common"
)

// SpliceGroup tracks a dispatcher's active copies through their final counter updates.
type SpliceGroup struct {
	ctx    context.Context
	cancel context.CancelFunc
	mu     sync.RWMutex
}

func NewSpliceGroup() *SpliceGroup {
	ctx, cancel := context.WithCancel(context.Background())
	return &SpliceGroup{ctx: ctx, cancel: cancel}
}

// Stop interrupts active copies and waits for their accounting to finish.
func (g *SpliceGroup) Stop() {
	g.cancel()
	g.mu.Lock()
	g.mu.Unlock()
}

// Begin keeps the entire chunked copy and its counter updates inside the shutdown barrier.
func (g *SpliceGroup) Begin(dst, src net.Conn) (func(), error) {
	g.mu.RLock()
	if err := g.ctx.Err(); err != nil {
		g.mu.RUnlock()
		return nil, err
	}
	stop := context.AfterFunc(g.ctx, func() {
		src.Close()
		dst.Close()
	})
	return func() { stop(); g.mu.RUnlock() }, nil
}

// SizeStatWriter counts bytes passed to Writer.
type SizeStatWriter struct {
	Counter interface{ Add(int64) int64 }
	Writer  Writer
	Splices *SpliceGroup
}

func (w *SizeStatWriter) WriteMultiBuffer(mb MultiBuffer) error {
	w.Counter.Add(int64(mb.Len()))
	return w.Writer.WriteMultiBuffer(mb)
}

func (w *SizeStatWriter) Close() error {
	return common.Close(w.Writer)
}

func (w *SizeStatWriter) Interrupt() {
	common.Interrupt(w.Writer)
}
