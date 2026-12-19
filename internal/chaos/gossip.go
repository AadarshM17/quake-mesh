package chaos

import (
	"context"

	"github.com/AadarshM17/quake-mesh/internal/gossip"
)

// Gossip returns node self's view of the network for membership traffic:
// pings and ping-reqs pass through the same crash, partition, drop, delay
// and reorder decisions as replica messages, and are logged with op "ping"
// or "ping-req". The helper's own ping to the target goes through the
// helper's wrapped transport, so a crashed target stays silent to everyone.
func (n *Net) Gossip(self string, inner gossip.Transport) gossip.Transport {
	return &gossipEndpoint{net: n, self: self, inner: inner}
}

type gossipEndpoint struct {
	net   *Net
	self  string
	inner gossip.Transport
}

func (g *gossipEndpoint) Ping(ctx context.Context, node string, m gossip.Message) (gossip.Message, error) {
	var ack gossip.Message
	err := g.net.send(ctx, g.self, node, "ping", "", func() error {
		var err error
		ack, err = g.inner.Ping(ctx, node, m)
		return err
	})
	return ack, err
}

func (g *gossipEndpoint) PingReq(ctx context.Context, via, target string, m gossip.Message) (gossip.Message, error) {
	var ack gossip.Message
	err := g.net.send(ctx, g.self, via, "ping-req", target, func() error {
		var err error
		ack, err = g.inner.PingReq(ctx, via, target, m)
		return err
	})
	return ack, err
}
