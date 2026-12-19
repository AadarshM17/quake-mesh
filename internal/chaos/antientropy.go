package chaos

import (
	"context"
	"fmt"

	"github.com/AadarshM17/quake-mesh/internal/antientropy"
	"github.com/AadarshM17/quake-mesh/internal/store"
)

// AntiEntropy returns node self's view of the network for Merkle-tree
// syncs: root, children and leaf requests and the record transfers that
// follow pass through the same crash, partition, drop, delay and reorder
// decisions as replica messages. They are logged with op "merkle-root",
// "merkle-children" or "merkle-leaves", and "put" or "get" for records.
func (n *Net) AntiEntropy(self string, inner antientropy.Peer) antientropy.Peer {
	return &aePeer{net: n, self: self, inner: inner}
}

type aePeer struct {
	net   *Net
	self  string
	inner antientropy.Peer
}

func (p *aePeer) Root(ctx context.Context, node, with string) (antientropy.TreeInfo, error) {
	var info antientropy.TreeInfo
	err := p.net.send(ctx, p.self, node, "merkle-root", with, func() error {
		var err error
		info, err = p.inner.Root(ctx, node, with)
		return err
	})
	return info, err
}

func (p *aePeer) Children(ctx context.Context, node, with string, level int, idx []int) ([][]uint64, error) {
	var out [][]uint64
	err := p.net.send(ctx, p.self, node, "merkle-children", fmt.Sprintf("%s/%d/%v", with, level, idx), func() error {
		var err error
		out, err = p.inner.Children(ctx, node, with, level, idx)
		return err
	})
	return out, err
}

func (p *aePeer) Leaves(ctx context.Context, node, with string, idx []int) ([]antientropy.TileDigestList, error) {
	var out []antientropy.TileDigestList
	err := p.net.send(ctx, p.self, node, "merkle-leaves", fmt.Sprintf("%s/%v", with, idx), func() error {
		var err error
		out, err = p.inner.Leaves(ctx, node, with, idx)
		return err
	})
	return out, err
}

func (p *aePeer) PutReplica(ctx context.Context, node string, r store.Record) error {
	key := fmt.Sprintf("%s@%d", r.Event.ID, r.Event.Updated)
	return p.net.send(ctx, p.self, node, "put", key, func() error {
		return p.inner.PutReplica(ctx, node, r)
	})
}

func (p *aePeer) GetReplica(ctx context.Context, node, id string) (store.Record, bool, error) {
	var (
		rec   store.Record
		found bool
	)
	err := p.net.send(ctx, p.self, node, "get", id, func() error {
		var err error
		rec, found, err = p.inner.GetReplica(ctx, node, id)
		return err
	})
	return rec, found, err
}
