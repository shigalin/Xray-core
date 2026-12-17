package routing

import (
	"context"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
)

// Dispatcher dispatches inbound requests to outbound handlers based on rules.
//
// xray:api:stable
type Dispatcher interface {
	// Dispatch returns a Ray for transporting data for the given request.
	Dispatch(ctx context.Context, dest net.Destination) (*buf.Link, error)
	DispatchLink(ctx context.Context, dest net.Destination, link *buf.Link) error
}

// SessionRebinder is an optional dispatcher hook for protocols that reuse a
// previously dispatched link. It must run before delivering data from a new
// authenticated session to that link. Policy remains with the dispatcher.
// DispatchLink implementations with this hook publish the admitted link to
// readers that implement SetSessionLink(buf.Link) before routing starts.
type SessionRebinder interface {
	RebindSession(ctx context.Context, link *buf.Link) error
}

// GetSessionRebinder preserves optional admission through dispatcher wrappers.
func GetSessionRebinder(dispatcher Dispatcher) SessionRebinder {
	if provider, ok := dispatcher.(interface{ SessionRebinder() SessionRebinder }); ok {
		return provider.SessionRebinder()
	}
	rebinder, _ := dispatcher.(SessionRebinder)
	return rebinder
}
