package core

import (
	"bytes"
	"context"
	"io"
	"testing"
	"time"

	"github.com/xtls/xray-core/app/routing"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
)

type udpReplyDispatcher struct {
	routing.Dispatcher
	reader buf.Reader
}

func (d udpReplyDispatcher) Dispatch(context.Context, net.Destination) (*buf.Link, error) {
	return &buf.Link{Reader: d.reader, Writer: buf.Discard}, nil
}

// A Reader may return its final bytes and EOF in the same call.
type replyWithEOF struct{}

func (replyWithEOF) Read(p []byte) (int, error) { return copy(p, "reply"), io.EOF }

func TestDialUDPLinkEOF(t *testing.T) {
	for _, tc := range []struct {
		name   string
		reader io.Reader
		want   string
	}{
		{"separate", bytes.NewReader([]byte("reply")), "reply"},
		{"together", replyWithEOF{}, "reply"},
		{"empty", bytes.NewReader(nil), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := udpReplyDispatcher{reader: &buf.SingleReader{Reader: tc.reader}}
			conn, err := DialUDP(t.Context(), &Instance{Dispatcher: d})
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			addr := &net.UDPAddr{IP: net.LocalHostIP.IP(), Port: 9}
			if _, err := conn.WriteTo([]byte("request"), addr); err != nil {
				t.Fatal(err)
			}
			// Wait for linkEnded before reading so a premature queue drain is observable.
			select {
			case <-conn.(*udpPacketConn).done.Wait():
			case <-time.After(2 * time.Second):
				t.Fatal("link EOF did not reach the packet connection")
			}
			reply := make([]byte, 16)
			if tc.want != "" {
				n, from, err := conn.ReadFrom(reply)
				if err != nil || string(reply[:n]) != tc.want || from == nil || from.String() != addr.String() {
					t.Fatalf("last reply = %q from %v, %v", reply[:n], from, err)
				}
			}
			if _, _, err := conn.ReadFrom(reply); err != io.EOF {
				t.Fatalf("read after last reply = %v, want EOF", err)
			}
			if _, err := conn.WriteTo([]byte("late"), addr); err != io.ErrClosedPipe {
				t.Fatalf("write after EOF = %v, want closed pipe", err)
			}
		})
	}
}
