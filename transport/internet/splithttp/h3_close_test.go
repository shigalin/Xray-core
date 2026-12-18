package splithttp

import (
	"context"
	stdnet "net"
	"testing"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol/tls/cert"
	"github.com/xtls/xray-core/testing/servers/udp"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/stat"
	"github.com/xtls/xray-core/transport/internet/tls"
)

func TestXHTTP3CloseReleasesUDPSocketSynchronously(t *testing.T) {
	generated, _ := cert.MustGenerate(nil, cert.DNSNames("localhost"))
	tlsCert := tls.ParseCertificate(generated)
	tlsCert.OneTimeLoading = true
	tlsCfg := &tls.Config{
		Certificate:  []*tls.Certificate{tlsCert},
		NextProtocol: []string{"h3"},
	}
	for i := range 5 {
		port := udp.PickPort()
		ln, err := ListenXH(t.Context(), net.LocalHostIP, port, &internet.MemoryStreamConfig{
			ProtocolName:     "xhttp",
			ProtocolSettings: &Config{Path: "/xhttp3"},
			SecurityType:     "tls",
			SecuritySettings: tlsCfg,
		}, func(context.Context, stat.Connection) {})
		if err != nil {
			t.Fatalf("iteration %d: ListenXH failed: %v", i, err)
		}
		addr := ln.Addr().String()
		if err := ln.Close(); err != nil {
			t.Fatalf("iteration %d: Close failed: %v", i, err)
		}
		// Immediately re-bind the exact same UDP port without SO_REUSEPORT.
		pc, err := stdnet.ListenPacket("udp4", addr)
		if err != nil {
			t.Fatalf("iteration %d: UDP port %s still bound after Close returned: %v", i, addr, err)
		}
		_ = pc.Close()
	}
}
