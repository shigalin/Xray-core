package internet

import (
	"context"
	goerrors "errors"
	"net/netip"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/pires/go-proxyproto"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/transport/internet/stat"
)

// ConnHandler receives a connection and its context, derived from the listener context.
type ConnHandler func(ctx context.Context, conn stat.Connection)

// AcceptStopper is implemented by listeners that can stop accepting new
// connections while established ones keep running. A replaced instance uses it
// to drain without competing for new connections on a shared SO_REUSEPORT port.
type AcceptStopper interface {
	StopAccepting() error
}

type ListenFunc func(ctx context.Context, address net.Address, port net.Port, settings *MemoryStreamConfig, handler ConnHandler) (Listener, error)

type Listener interface {
	Close() error
	Addr() net.Addr
}

type onceCloseListener struct {
	net.Listener
	close func() error
}

func (l *onceCloseListener) Close() error { return l.close() }

// NewOnceCloseListener lets the transport and its server close the same
// listener without running the underlying Close more than once.
func NewOnceCloseListener(listener net.Listener) net.Listener {
	return &onceCloseListener{Listener: listener, close: sync.OnceValue(listener.Close)}
}

var effectiveListener = DefaultListener{}

type DefaultListener struct {
	controllers []func(network, address string, c syscall.RawConn) error
}

// FileLocker is UDS access lock
type FileLocker struct {
	path string
	file *os.File
}

// ListenSystemTCP listens on a local address for incoming TCP connections.
//
// xray:api:beta
func ListenSystemTCP(ctx context.Context, addr net.Addr, sockopt *SocketConfig) (net.Listener, error) {
	return effectiveListener.Listen(ctx, addr, sockopt)
}

// ListenSystemUDP listens on a local address for incoming UDP connections.
//
// xray:api:beta
func ListenSystemUDP(ctx context.Context, addr net.Addr, sockopt *SocketConfig) (net.PacketConn, error) {
	conn, err := effectiveListener.ListenPacket(ctx, addr, sockopt)
	if udpConn, ok := conn.(*net.UDPConn); ok && runtime.GOOS == "windows" {
		return &windowsUDPConn{udpConn}, err
	}
	return conn, err
}

// windowsUDPConn skips datagrams that are larger than the buffer, only Windows returns an error for them (WSAEMSGSIZE).
type windowsUDPConn struct {
	*net.UDPConn
}

func (c *windowsUDPConn) ReadFrom(p []byte) (int, net.Addr, error) {
	for {
		n, addr, err := c.UDPConn.ReadFrom(p)
		if !goerrors.Is(err, syscall.Errno(10040)) {
			return n, addr, err
		}
	}
}

func getControlFunc(ctx context.Context, sockopt *SocketConfig, controllers []func(network, address string, c syscall.RawConn) error) func(network, address string, c syscall.RawConn) error {
	return func(network, address string, c syscall.RawConn) error {
		return c.Control(func(fd uintptr) {
			for _, controller := range controllers {
				if err := controller(network, address, c); err != nil {
					errors.LogInfoInner(ctx, err, "failed to apply external controller")
				}
			}

			if sockopt != nil {
				if err := applyInboundSocketOptions(network, fd, sockopt); err != nil {
					errors.LogInfoInner(ctx, err, "failed to apply socket options to incoming connection")
				}
			}

			setReusePort(fd)
		})
	}
}

// For some reason, other component of ray will assume the listener is a TCP listener and have valid remote address.
// But in fact it doesn't. So we need to wrap the listener to make it return 0.0.0.0(unspecified) as remote address.
// If other issues encountered, we should able to fix it here.
type UnixListenerWrapper struct {
	*net.UnixListener
	locker *FileLocker
}

func (l *UnixListenerWrapper) Accept() (net.Conn, error) {
	conn, err := l.UnixListener.Accept()
	if err != nil {
		return nil, err
	}
	return &UnixConnWrapper{UnixConn: conn.(*net.UnixConn)}, nil
}

func (l *UnixListenerWrapper) Close() error {
	if l.locker != nil {
		l.locker.Release()
		l.locker = nil
	}
	return l.UnixListener.Close()
}

type UnixConnWrapper struct {
	*net.UnixConn
}

func (conn *UnixConnWrapper) RemoteAddr() net.Addr {
	return &net.TCPAddr{
		IP: []byte{0, 0, 0, 0},
	}
}

// HasProxyProtocol reports whether the listener accepts PROXY protocol headers
// on all connections or from configured trusted peers.
func (x *SocketConfig) HasProxyProtocol() bool {
	return x.GetAcceptProxyProtocol() || len(x.GetProxyProtocolTrustedIps()) > 0
}

// ValidateProxyProtocolTrustedIPs validates the configured IP/CIDR allowlist
// for PROXY protocol peers.
func ValidateProxyProtocolTrustedIPs(trustedIPs []string) error {
	_, err := parseProxyProtocolTrustedIPs(trustedIPs)
	return err
}

func parseProxyProtocolTrustedIPs(trustedIPs []string) ([]netip.Prefix, error) {
	prefixes := make([]netip.Prefix, 0, len(trustedIPs))
	for _, raw := range trustedIPs {
		if strings.Contains(raw, "/") {
			prefix, err := netip.ParsePrefix(raw)
			if err != nil {
				return nil, errors.New("invalid CIDR: ", raw).Base(err)
			}
			if prefix.Addr().Is4In6() && prefix.Bits() >= 96 {
				prefix = netip.PrefixFrom(prefix.Addr().Unmap(), prefix.Bits()-96)
			} else {
				prefix = prefix.Masked()
			}
			prefixes = append(prefixes, prefix)
			continue
		}
		addr, err := netip.ParseAddr(raw)
		if err != nil || addr.Zone() != "" {
			return nil, errors.New("invalid IP: ", raw)
		}
		addr = addr.Unmap()
		prefixes = append(prefixes, netip.PrefixFrom(addr, addr.BitLen()))
	}
	return prefixes, nil
}

func proxyProtocolTrustedPolicy(trustedIPs []string) (proxyproto.ConnPolicyFunc, error) {
	prefixes, err := parseProxyProtocolTrustedIPs(trustedIPs)
	if err != nil {
		return nil, err
	}
	return func(opts proxyproto.ConnPolicyOptions) (proxyproto.Policy, error) {
		tcpAddr, ok := opts.Upstream.(*net.TCPAddr)
		if !ok || tcpAddr == nil {
			return proxyproto.REJECT, proxyproto.ErrInvalidUpstream
		}
		ip, ok := netip.AddrFromSlice(tcpAddr.IP)
		if !ok {
			return proxyproto.REJECT, proxyproto.ErrInvalidUpstream
		}
		ip = ip.Unmap()
		for _, prefix := range prefixes {
			if prefix.Contains(ip) {
				return proxyproto.REQUIRE, nil
			}
		}
		return proxyproto.SKIP, nil
	}, nil
}

func (dl *DefaultListener) Listen(ctx context.Context, addr net.Addr, sockopt *SocketConfig) (l net.Listener, err error) {
	var proxyPolicy proxyproto.ConnPolicyFunc
	if trustedIPs := sockopt.GetProxyProtocolTrustedIps(); len(trustedIPs) > 0 {
		if _, ok := addr.(*net.TCPAddr); !ok {
			return nil, errors.New("proxyProtocolTrustedIPs is only supported on TCP listeners")
		}
		// Classify the original TCP peer before reading anything from the connection.
		proxyPolicy, err = proxyProtocolTrustedPolicy(trustedIPs)
		if err != nil {
			return nil, errors.New("invalid proxyProtocolTrustedIPs").Base(err)
		}
	} else if sockopt.GetAcceptProxyProtocol() {
		proxyPolicy = func(proxyproto.ConnPolicyOptions) (proxyproto.Policy, error) {
			return proxyproto.REQUIRE, nil
		}
	}

	var lc net.ListenConfig
	var network, address string
	// callback is called after the Listen function returns
	callback := func(l net.Listener, err error) (net.Listener, error) {
		return l, err
	}

	switch addr := addr.(type) {
	case *net.TCPAddr:
		network = addr.Network()
		address = addr.String()
		lc.Control = getControlFunc(ctx, sockopt, dl.controllers)
		// default disable keepalive
		lc.KeepAlive = -1
		if sockopt != nil {
			if sockopt.TcpKeepAliveIdle*sockopt.TcpKeepAliveInterval < 0 {
				return nil, errors.New("invalid TcpKeepAliveIdle or TcpKeepAliveInterval value: ", sockopt.TcpKeepAliveIdle, " ", sockopt.TcpKeepAliveInterval)
			}
			lc.KeepAliveConfig = net.KeepAliveConfig{
				Enable:   false,
				Idle:     -1,
				Interval: -1,
				Count:    -1,
			}
			if sockopt.TcpKeepAliveIdle > 0 {
				lc.KeepAliveConfig.Enable = true
				lc.KeepAliveConfig.Idle = time.Duration(sockopt.TcpKeepAliveIdle) * time.Second
			}
			if sockopt.TcpKeepAliveInterval > 0 {
				lc.KeepAliveConfig.Enable = true
				lc.KeepAliveConfig.Interval = time.Duration(sockopt.TcpKeepAliveInterval) * time.Second
			}
			if sockopt.TcpMptcp {
				lc.SetMultipathTCP(true)
			}
		}
	case *net.UnixAddr:
		lc.Control = nil
		network = addr.Network()
		address = addr.Name

		if (runtime.GOOS == "linux" || runtime.GOOS == "android") && address[0] == '@' {
			// linux abstract unix domain socket is lockfree
			if len(address) > 1 && address[1] == '@' {
				// but may need padding to work with haproxy
				fullAddr := make([]byte, len(syscall.RawSockaddrUnix{}.Path))
				copy(fullAddr, address[1:])
				address = string(fullAddr)
			}
		} else {
			// split permission from address
			var filePerm *os.FileMode
			if s := strings.Split(address, ","); len(s) == 2 {
				address = s[0]
				perm, perr := strconv.ParseUint(s[1], 8, 32)
				if perr != nil {
					return nil, errors.New("failed to parse permission: " + s[1]).Base(perr)
				}

				mode := os.FileMode(perm)
				filePerm = &mode
			}
			// normal unix domain socket needs lock
			locker := &FileLocker{
				path: address + ".lock",
			}
			if err := locker.Acquire(); err != nil {
				return nil, err
			}

			// set callback to combine listener and set permission
			callback = func(l net.Listener, err error) (net.Listener, error) {
				if err != nil {
					locker.Release()
					return nil, err
				}
				l = &UnixListenerWrapper{UnixListener: l.(*net.UnixListener), locker: locker}
				if filePerm == nil {
					return l, nil
				}
				err = os.Chmod(address, *filePerm)
				if err != nil {
					l.Close()
					return nil, errors.New("failed to set permission for " + address).Base(err)
				}
				return l, nil
			}
		}
	}

	l, err = callback(lc.Listen(ctx, network, address))
	if err == nil && proxyPolicy != nil {
		l = &proxyproto.Listener{Listener: l, ConnPolicy: proxyPolicy}
	}
	return l, err
}

func (dl *DefaultListener) ListenPacket(ctx context.Context, addr net.Addr, sockopt *SocketConfig) (net.PacketConn, error) {
	if len(sockopt.GetProxyProtocolTrustedIps()) > 0 {
		errors.LogWarning(ctx, "proxyProtocolTrustedIPs is ignored on UDP listener ", addr)
	}
	var lc net.ListenConfig

	lc.Control = getControlFunc(ctx, sockopt, dl.controllers)

	return lc.ListenPacket(ctx, addr.Network(), addr.String())
}

// RegisterListenerController adds a controller to the effective system listener.
// The controller can be used to operate on file descriptors before they are put into use.
//
// xray:api:beta
func RegisterListenerController(controller func(network, address string, c syscall.RawConn) error) error {
	if controller == nil {
		return errors.New("nil listener controller")
	}

	effectiveListener.controllers = append(effectiveListener.controllers, controller)
	return nil
}
