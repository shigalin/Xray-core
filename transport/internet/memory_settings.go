package internet

import "github.com/xtls/xray-core/common/errors"

func (m *MemoryStreamConfig) hasInboundProxyProtocol() bool {
	if m == nil {
		return false
	}
	if m.SocketSettings.HasProxyProtocol() {
		return true
	}
	if pp, ok := m.ProtocolSettings.(interface{ GetAcceptProxyProtocol() bool }); ok && pp.GetAcceptProxyProtocol() {
		return true
	}
	return false
}

// ValidateInboundTCP checks inbound stream settings that will create a TCP listener.
func (m *MemoryStreamConfig) ValidateInboundTCP() error {
	if m == nil {
		return nil
	}
	if trustedIPs := m.SocketSettings.GetProxyProtocolTrustedIps(); len(trustedIPs) > 0 {
		if err := ValidateProxyProtocolTrustedIPs(trustedIPs); err != nil {
			return errors.New("invalid proxyProtocolTrustedIPs").Base(err)
		}
	}
	if m.hasInboundProxyProtocol() && m.hasProxyProtocolMask() {
		return errors.New("finalmask proxy-protocol cannot be combined with acceptProxyProtocol or proxyProtocolTrustedIPs")
	}
	return nil
}

// ValidateInboundUnix checks inbound stream settings that will create a Unix domain socket listener.
func (m *MemoryStreamConfig) ValidateInboundUnix() error {
	if m == nil {
		return nil
	}
	if len(m.SocketSettings.GetProxyProtocolTrustedIps()) > 0 {
		return errors.New("proxyProtocolTrustedIPs is only supported on TCP listeners")
	}
	if m.hasInboundProxyProtocol() && m.hasProxyProtocolMask() {
		return errors.New("finalmask proxy-protocol cannot be combined with acceptProxyProtocol or proxyProtocolTrustedIPs")
	}
	return nil
}
