package core_test

import (
	"strings"
	"testing"

	"github.com/xtls/xray-core/app/dispatcher"
	appdns "github.com/xtls/xray-core/app/dns"
	"github.com/xtls/xray-core/app/dns/localdns"
	"github.com/xtls/xray-core/app/proxyman"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/common/uuid"
	. "github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/proxy/dokodemo"
	"github.com/xtls/xray-core/proxy/vless"
	vlessoutbound "github.com/xtls/xray-core/proxy/vless/outbound"
	"github.com/xtls/xray-core/proxy/vmess"
	"github.com/xtls/xray-core/proxy/vmess/outbound"
	"github.com/xtls/xray-core/testing/servers/tcp"
	"google.golang.org/protobuf/proto"
)

func TestXrayDefaultDNS(t *testing.T) {
	instance, err := New(&Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = instance.Close() })
	if _, ok := instance.DNS.(*localdns.Client); !ok {
		t.Fatalf("default DNS client = %T", instance.DNS)
	}
}

func TestXrayEmptyDNSWithoutDispatcher(t *testing.T) {
	instance, err := New(&Config{
		App: []*serial.TypedMessage{
			serial.ToTypedMessage(&appdns.Config{}),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = instance.Close() })
	if _, ok := instance.DNS.(*appdns.DNS); !ok {
		t.Fatalf("configured DNS client = %T", instance.DNS)
	}
}

func TestProtobufOutboundMultiplex(t *testing.T) {
	for _, name := range []string{"vless", "vmess"} {
		t.Run(name, func(t *testing.T) {
			id := uuid.New()
			endpoint := &protocol.ServerEndpoint{Address: net.NewIPOrDomain(net.LocalHostIP), Port: 443}
			build := func(mux *vless.Multiplex) (*Instance, error) {
				var settings proto.Message
				if name == "vless" {
					endpoint.User = &protocol.User{Account: serial.ToTypedMessage(&vless.Account{Id: id.String()})}
					settings = &vlessoutbound.Config{Vnext: endpoint, Multiplex: mux}
				} else {
					endpoint.User = &protocol.User{Account: serial.ToTypedMessage(&vmess.Account{Id: id.String()})}
					settings = &outbound.Config{Receiver: endpoint, Multiplex: mux}
				}
				return New(&Config{Outbound: []*OutboundHandlerConfig{{ProxySettings: serial.ToTypedMessage(settings)}}})
			}

			// Older protobufs contain only the pool sizes and UDP/443 policy.
			inst, err := build(&vless.Multiplex{MaxInnerConns: 4, XudpMaxInnerConns: 8})
			if err != nil {
				t.Fatal(err)
			}
			defer inst.Close()
			settings, err := inst.Outbound.GetDefaultHandler().ProxySettings().GetInstance()
			if err != nil {
				t.Fatal(err)
			}
			mux := settings.(interface{ GetMultiplex() *vless.Multiplex }).GetMultiplex()
			if mux.GetMaxReuseTimes() != 1024 || mux.GetXudpMaxReuseTimes() != 1024 || mux.GetXudpProxyUDP443() != "reject" {
				t.Errorf("unexpected multiplex defaults: %v", mux)
			}
			for reason, invalid := range map[string]*vless.Multiplex{
				"non-negative":              {MaxInnerConns: 4, MaxReuseTimes: -1},
				`unknown "xudpProxyUDP443"`: {XudpMaxInnerConns: 8, XudpProxyUDP443: "invalid"},
			} {
				got, err := build(invalid)
				if got != nil {
					got.Close()
				}
				if err == nil || !strings.Contains(err.Error(), reason) {
					t.Errorf("expected %q, got %v", reason, err)
				}
			}
		})
	}
}

func TestXrayClose(t *testing.T) {
	port := tcp.PickPort()

	userID := uuid.New()
	config := &Config{
		App: []*serial.TypedMessage{
			serial.ToTypedMessage(&dispatcher.Config{}),
			serial.ToTypedMessage(&proxyman.InboundConfig{}),
			serial.ToTypedMessage(&proxyman.OutboundConfig{}),
		},
		Inbound: []*InboundHandlerConfig{
			{
				ReceiverSettings: serial.ToTypedMessage(&proxyman.ReceiverConfig{
					PortList: &net.PortList{
						Range: []*net.PortRange{net.SinglePortRange(port)},
					},
					Listen: net.NewIPOrDomain(net.LocalHostIP),
				}),
				ProxySettings: serial.ToTypedMessage(&dokodemo.Config{
					RewriteAddress:  net.NewIPOrDomain(net.LocalHostIP),
					RewritePort:     uint32(0),
					AllowedNetworks: []net.Network{net.Network_TCP},
				}),
			},
		},
		Outbound: []*OutboundHandlerConfig{
			{
				ProxySettings: serial.ToTypedMessage(&outbound.Config{
					Receiver: &protocol.ServerEndpoint{
						Address: net.NewIPOrDomain(net.LocalHostIP),
						Port:    uint32(0),
						User: &protocol.User{
							Account: serial.ToTypedMessage(&vmess.Account{
								Id: userID.String(),
							}),
						},
					},
				}),
			},
		},
	}

	cfgBytes, err := proto.Marshal(config)
	common.Must(err)

	server, err := StartInstance("protobuf", cfgBytes)
	common.Must(err)
	server.Close()
}
