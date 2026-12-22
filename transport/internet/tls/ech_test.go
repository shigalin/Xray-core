package tls

import (
	"crypto/ecdh"
	"crypto/hpke"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/miekg/dns"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/http2"
	"golang.org/x/crypto/cryptobyte"
)

// Build a single ECHConfig using the same suite as the tls ech command.
func testECHKey(t *testing.T) tls.EncryptedClientHelloKey {
	t.Helper()
	key, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	var b cryptobyte.Builder
	b.AddUint16(0xfe0d)
	b.AddUint16LengthPrefixed(func(c *cryptobyte.Builder) {
		c.AddUint8(1) // config_id
		c.AddUint16(hpke.DHKEM(ecdh.X25519()).ID())
		c.AddUint16LengthPrefixed(func(p *cryptobyte.Builder) { p.AddBytes(key.PublicKey().Bytes()) })
		c.AddUint16LengthPrefixed(func(s *cryptobyte.Builder) {
			s.AddUint16(hpke.HKDFSHA256().ID())
			s.AddUint16(hpke.AES128GCM().ID())
		})
		c.AddUint8(0) // maximum_name_length
		c.AddUint8LengthPrefixed(func(n *cryptobyte.Builder) { n.AddBytes([]byte("public.example.org")) })
		c.AddUint16(0) // extensions
	})
	return tls.EncryptedClientHelloKey{Config: b.BytesOrPanic(), PrivateKey: key.Bytes()}
}

func TestECHDial(t *testing.T) {
	const domain = "example.com" // covered by the httptest certificate
	const configDomain = "config.example.org"
	key := testECHKey(t)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !r.TLS.ECHAccepted || r.TLS.ServerName != domain {
			t.Error("server did not receive the encrypted inner server name")
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	server.TLS = &tls.Config{EncryptedClientHelloKeys: []tls.EncryptedClientHelloKey{key}}
	server.StartTLS()
	defer server.Close()
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())

	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	list := append(binary.BigEndian.AppendUint16(nil, uint16(len(key.Config))), key.Config...)
	var queries atomic.Int32
	resolver := &dns.Server{PacketConn: pc, Handler: dns.HandlerFunc(func(w dns.ResponseWriter, req *dns.Msg) {
		queries.Add(1)
		resp := new(dns.Msg).SetReply(req)
		if len(req.Question) == 1 && req.Question[0].Qtype == dns.TypeHTTPS && req.Question[0].Name == dns.Fqdn(configDomain) {
			resp.Answer = []dns.RR{&dns.HTTPS{SVCB: dns.SVCB{
				Hdr:      dns.RR_Header{Name: req.Question[0].Name, Rrtype: dns.TypeHTTPS, Class: dns.ClassINET, Ttl: 60},
				Priority: 1,
				Target:   ".",
				Value:    []dns.SVCBKeyValue{&dns.SVCBECHConfig{ECH: list}},
			}}}
		}
		if err := w.WriteMsg(resp); err != nil {
			t.Error(err)
		}
	})}
	go func() {
		if err := resolver.ActivateAndServe(); err != nil {
			t.Error(err)
		}
	}()
	defer resolver.Shutdown()

	addr := "udp://" + pc.LocalAddr().String()
	cacheKey := ECHCacheKey(addr, configDomain, nil)
	defer GlobalECHConfigCache.Delete(cacheKey)
	config := &Config{ServerName: domain, EchConfigList: configDomain + "+" + addr, NextProtocol: []string{"http/1.1"}}
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			cfg := config.GetTLSConfig()
			cfg.RootCAs = roots
			tr := &http.Transport{TLSClientConfig: cfg, DisableKeepAlives: true}
			client := &http.Client{Transport: tr, Timeout: 5 * time.Second}
			resp, err := client.Get(server.URL)
			if err != nil {
				t.Error(err)
				return
			}
			defer resp.Body.Close()
			if !resp.TLS.ECHAccepted {
				t.Error("client did not negotiate ECH")
			}
		})
	}
	wg.Wait()
	if got := queries.Load(); got != 1 {
		t.Errorf("got %d DNS queries for concurrent dials, want 1", got)
	}
	cache, ok := GlobalECHConfigCache.Load(cacheKey)
	if !ok || !cache.UpdateLock.TryLock() {
		t.Fatal("ECH cache missing or still locked")
	}
	defer cache.UpdateLock.Unlock()
	if record := cache.configRecord.Load(); record == nil || !slices.Equal(record.config, list) {
		t.Error("cached ECH config differs from the DNS answer")
	}
}

func TestECHDialFail(t *testing.T) {
	config := &Config{
		ServerName:    "cloudflare.com",
		EchConfigList: "https://0.0.0.0",
	}
	tlsConfig := config.GetTLSConfig()
	if !slices.Equal(tlsConfig.EncryptedClientHelloConfigList, []byte{1, 1, 4, 5, 1, 4}) {
		t.Error("ECH config should be invalid when query failed", " but got ", tlsConfig.EncryptedClientHelloConfigList)
	}
}

func TestECHDNSQueryChromium(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	common.Must(err)
	defer ln.Close()
	go dnsQuery("h2c://"+ln.Addr().String()+"/dns-query", "example.com", nil) // h2c, so the frames come in the clear
	conn, err := ln.Accept()
	common.Must(err)
	defer conn.Close()
	if _, err := io.ReadFull(conn, make([]byte, len(http2.ClientPreface))); err != nil {
		t.Fatal(err)
	}
	f, err := http2.NewFramer(nil, conn).ReadFrame()
	if s, ok := f.(*http2.SettingsFrame); !ok {
		t.Fatal(f, err)
	} else if v, _ := s.Value(http2.SettingInitialWindowSize); v != 6<<20 {
		t.Fatalf("INITIAL_WINDOW_SIZE %d, want 6 MiB like Chromium", v)
	}
}
