package hysteria

import (
	"context"
	gotls "crypto/tls"
	"net/http"
	"testing"
	"time"

	"github.com/apernet/quic-go"
	"github.com/apernet/quic-go/http3"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/protocol/tls/cert"
	"github.com/xtls/xray-core/proxy/hysteria/account"
	"github.com/xtls/xray-core/testing/servers/udp"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/stat"
	"github.com/xtls/xray-core/transport/internet/tls"
)

func TestHysteriaUserRemovalClosesQUICConn(t *testing.T) {
	val := account.NewValidator(t.Context())
	acc, err := (&account.Account{Auth: "secret-token"}).AsAccount()
	if err != nil {
		t.Fatal(err)
	}
	if err := val.Add(&protocol.MemoryUser{Email: "alice@example.com", Account: acc}); err != nil {
		t.Fatal(err)
	}

	generated, _ := cert.MustGenerate(nil, cert.DNSNames("localhost"))
	tlsCert := tls.ParseCertificate(generated)
	tlsCert.OneTimeLoading = true
	tlsCfg := &tls.Config{
		Certificate: []*tls.Certificate{tlsCert},
	}
	port := udp.PickPort()
	ctx := ContextWithValidator(t.Context(), val)
	ln, err := Listen(ctx, net.LocalHostIP, port, &internet.MemoryStreamConfig{
		ProtocolName:     "hysteria",
		ProtocolSettings: &Config{},
		SecurityType:     "tls",
		SecuritySettings: tlsCfg,
	}, func(_ context.Context, conn stat.Connection) {
		_ = conn.Close()
	})
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	dialCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	qconn, err := quic.DialAddr(dialCtx, ln.Addr().String(), &gotls.Config{
		InsecureSkipVerify: true,
		NextProtos:         []string{"h3"},
		ServerName:         "localhost",
	}, &quic.Config{EnableDatagrams: true})
	if err != nil {
		t.Fatal(err)
	}
	defer qconn.CloseWithError(0, "")

	tr := &http3.Transport{}
	cc := tr.NewClientConn(qconn)
	req, err := http.NewRequestWithContext(dialCtx, http.MethodPost, "https://"+URLHost+URLPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set(RequestHeaderAuth, "secret-token")
	resp, err := cc.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != StatusAuthOK {
		t.Fatalf("auth status = %d, want %d", resp.StatusCode, StatusAuthOK)
	}

	// Revoke user: server must close the parent QUIC connection promptly.
	if err := val.DelByEmail("alice@example.com"); err != nil {
		t.Fatal(err)
	}

	select {
	case <-qconn.Context().Done():
	case <-time.After(2 * time.Second):
		t.Fatal("QUIC connection stayed open after user removal")
	}
}
