package antientropy

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/replicate"
	"github.com/AadarshM17/quake-mesh/internal/ring"
	"github.com/AadarshM17/quake-mesh/internal/store"
)

// TreeInfo describes the tree a node keeps for one co-replica.
type TreeInfo struct {
	Root   uint64 `json:"root"`
	Height int    `json:"height"`
	Leaves int    `json:"leaves"`
}

// TileDigestList pairs a tile with the digests a node holds in it.
type TileDigestList struct {
	Tile    ingest.Tile `json:"tile"`
	Digests []Digest    `json:"digests"`
}

// Peer reaches another node's anti-entropy routes and local store. with is
// the node asking: the remote tree covers the tiles the two share.
type Peer interface {
	replicate.Transport
	// Root returns node's tree for the tiles it shares with `with`.
	Root(ctx context.Context, node, with string) (TreeInfo, error)
	// Children returns, for each index in idx, the child hashes of the
	// node at that index and level.
	Children(ctx context.Context, node, with string, level int, idx []int) ([][]uint64, error)
	// Leaves returns the digests of the tiles at the given leaf indexes.
	Leaves(ctx context.Context, node, with string, idx []int) ([]TileDigestList, error)
}

// maxBatch caps the indexes sent in one Children or Leaves request.
const maxBatch = 256

// Stats is the anti-entropy section of GET /cluster/status.
type Stats struct {
	Syncs      int `json:"syncs"`      // tree comparisons with a co-replica that finished
	Equal      int `json:"equal"`      // of those, how many found equal roots
	RoundTrips int `json:"roundTrips"` // tree and digest requests sent
	Tiles      int `json:"tiles"`      // leaves (tiles) found different
	Pulled     int `json:"pulled"`     // records fetched from a co-replica and stored
	Pushed     int `json:"pushed"`     // records sent to a co-replica
	Failed     int `json:"failed"`     // syncs or transfers that returned an error
}

// Result reports one sync with one co-replica.
type Result struct {
	Peer       string   `json:"peer"`
	Equal      bool     `json:"equal"` // roots matched, nothing else was sent
	RoundTrips int      `json:"roundTrips"`
	Tiles      int      `json:"tiles"` // differing leaves
	Pulled     []string `json:"pulled"`
	Pushed     []string `json:"pushed"`
}

// Node runs anti-entropy for one member.
type Node struct {
	Self  string
	Ring  *ring.Ring
	N     int // replicas per tile
	Local *store.Store

	mu    sync.Mutex
	stats Stats

	// sharedMu serialises computing shared; a caller that finds the
	// lists stale computes them for every peer at once while the others
	// wait, instead of each scanning the ring again.
	sharedMu sync.Mutex
	shared   sharedTiles
	scans    int // ring scans done, for tests
}

// sharedTiles holds, for one ring membership, the tiles this node shares
// with each peer.
type sharedTiles struct {
	members string                   // ring members the lists were computed for
	byPeer  map[string][]ingest.Tile // peer -> tiles both own, in AllTiles order
}

// Stats returns a copy of the counters.
func (n *Node) Stats() Stats {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.stats
}

// SharedTiles lists, in ingest.AllTiles order, the tiles whose N owners
// include both this node and peer. One scan of every tile's owners fills
// the lists for all peers; they are cached until the ring's membership
// changes.
func (n *Node) SharedTiles(peer string) []ingest.Tile {
	members := strings.Join(n.Ring.Members(), ",")
	n.sharedMu.Lock()
	defer n.sharedMu.Unlock()
	if n.shared.byPeer == nil || n.shared.members != members {
		byPeer := map[string][]ingest.Tile{}
		for _, t := range ingest.AllTiles() {
			owners := n.Ring.Owners(string(t), n.N)
			if !slices.Contains(owners, n.Self) {
				continue
			}
			for _, o := range owners {
				if o != n.Self {
					byPeer[o] = append(byPeer[o], t)
				}
			}
		}
		n.shared = sharedTiles{members: members, byPeer: byPeer}
		n.scans++
	}
	return n.shared.byPeer[peer]
}

// Tree builds this node's current tree for the tiles it shares with peer.
func (n *Node) Tree(peer string) *Tree { return Build(n.Local, n.SharedTiles(peer)) }

// IsMember reports whether node is on the ring.
func (n *Node) IsMember(node string) bool {
	for _, m := range n.Ring.Members() {
		if m == node {
			return true
		}
	}
	return false
}

// Sync compares this node's tree with peer's and exchanges only the records
// that differ: records the peer holds newer or this node lacks are fetched
// and stored here; records this node holds newer or the peer lacks are sent.
func (n *Node) Sync(ctx context.Context, p Peer, peer string) (Result, error) {
	res, err := n.sync(ctx, p, peer)
	n.mu.Lock()
	defer n.mu.Unlock()
	n.stats.RoundTrips += res.RoundTrips
	n.stats.Tiles += res.Tiles
	n.stats.Pulled += len(res.Pulled)
	n.stats.Pushed += len(res.Pushed)
	if err != nil {
		n.stats.Failed++
		return res, err
	}
	n.stats.Syncs++
	if res.Equal {
		n.stats.Equal++
	}
	return res, nil
}

func (n *Node) sync(ctx context.Context, p Peer, peer string) (Result, error) {
	res := Result{Peer: peer}
	local := n.Tree(peer)
	info, err := p.Root(ctx, peer, n.Self)
	res.RoundTrips++
	if err != nil {
		return res, err
	}
	if info.Leaves != local.Leaves() || info.Height != local.Height() {
		return res, fmt.Errorf("antientropy: %s has %d leaves in %d levels, %s has %d in %d",
			peer, info.Leaves, info.Height, n.Self, local.Leaves(), local.Height())
	}
	if info.Root == local.Root() {
		res.Equal = true
		return res, nil
	}

	// Walk down from the root, keeping only the nodes whose hashes differ.
	diff := []int{0}
	for level := local.Height(); level > 0 && len(diff) > 0; level-- {
		var next []int
		for start := 0; start < len(diff); start += maxBatch {
			part := diff[start:min(start+maxBatch, len(diff))]
			remote, err := p.Children(ctx, peer, n.Self, level, part)
			res.RoundTrips++
			if err != nil {
				return res, err
			}
			if len(remote) != len(part) {
				return res, fmt.Errorf("antientropy: %s returned %d child lists for %d nodes", peer, len(remote), len(part))
			}
			for k, i := range part {
				mine := local.Children(level, i)
				if len(remote[k]) != len(mine) {
					return res, fmt.Errorf("antientropy: %s node %d/%d has %d children, want %d", peer, level, i, len(remote[k]), len(mine))
				}
				for j := range mine {
					if mine[j] != remote[k][j] {
						next = append(next, i*Fanout+j)
					}
				}
			}
		}
		diff = next
	}
	res.Tiles = len(diff)

	var pull, push []string
	for start := 0; start < len(diff); start += maxBatch {
		part := diff[start:min(start+maxBatch, len(diff))]
		remote, err := p.Leaves(ctx, peer, n.Self, part)
		res.RoundTrips++
		if err != nil {
			return res, err
		}
		if len(remote) != len(part) {
			return res, fmt.Errorf("antientropy: %s returned %d tiles for %d leaves", peer, len(remote), len(part))
		}
		for k, i := range part {
			if remote[k].Tile != local.Tiles[i] {
				return res, fmt.Errorf("antientropy: %s leaf %d is tile %s, want %s", peer, i, remote[k].Tile, local.Tiles[i])
			}
			pl, ps := compare(TileDigests(n.Local, local.Tiles[i]), remote[k].Digests)
			pull, push = append(pull, pl...), append(push, ps...)
		}
	}

	var errs []error
	for _, id := range pull {
		r, found, err := p.GetReplica(ctx, peer, id)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if found {
			n.Local.Put(r)
			res.Pulled = append(res.Pulled, id)
		}
	}
	for _, id := range push {
		r, ok := n.Local.Get(id)
		if !ok {
			continue
		}
		if err := p.PutReplica(ctx, peer, r); err != nil {
			errs = append(errs, err)
			continue
		}
		res.Pushed = append(res.Pushed, id)
	}
	return res, errors.Join(errs...)
}

// compare returns the ids to fetch (remote newer or missing here) and to
// send (local newer or missing there).
func compare(local, remote []Digest) (pull, push []string) {
	mine := make(map[string]Digest, len(local))
	for _, d := range local {
		mine[d.ID] = d
	}
	theirs := make(map[string]Digest, len(remote))
	for _, d := range remote {
		theirs[d.ID] = d
		if l, ok := mine[d.ID]; !ok || newer(d, l) {
			pull = append(pull, d.ID)
		}
	}
	for _, d := range local {
		if r, ok := theirs[d.ID]; !ok || newer(d, r) {
			push = append(push, d.ID)
		}
	}
	return pull, push
}

// SyncAll syncs with every other ring member that shares tiles with this
// node, one after another, and returns the results in member order.
func (n *Node) SyncAll(ctx context.Context, p Peer) ([]Result, error) {
	var out []Result
	var errs []error
	for _, m := range n.Ring.Members() {
		if m == n.Self || len(n.SharedTiles(m)) == 0 {
			continue
		}
		r, err := n.Sync(ctx, p, m)
		out = append(out, r)
		if err != nil {
			errs = append(errs, fmt.Errorf("sync with %s: %w", m, err))
		}
	}
	return out, errors.Join(errs...)
}

// Run calls SyncAll every interval until ctx is cancelled. Errors are
// counted in Stats and retried on the next round.
func (n *Node) Run(ctx context.Context, p Peer, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			_, _ = n.SyncAll(ctx, p)
		}
	}
}

// Errors from the Serve methods, for the HTTP layer to map to status codes.
var (
	ErrUnknownPeer = errors.New("antientropy: peer is not a ring member")
	ErrBadNode     = errors.New("antientropy: no such tree node")
)

// ServeRoot answers Peer.Root for the asking node `with`.
func (n *Node) ServeRoot(with string) (TreeInfo, error) {
	if !n.IsMember(with) {
		return TreeInfo{}, ErrUnknownPeer
	}
	t := n.Tree(with)
	return TreeInfo{Root: t.Root(), Height: t.Height(), Leaves: t.Leaves()}, nil
}

// ServeChildren answers Peer.Children.
func (n *Node) ServeChildren(with string, level int, idx []int) ([][]uint64, error) {
	if !n.IsMember(with) {
		return nil, ErrUnknownPeer
	}
	if len(idx) > maxBatch {
		return nil, fmt.Errorf("%w: at most %d indexes per request", ErrBadNode, maxBatch)
	}
	t := n.Tree(with)
	out := make([][]uint64, len(idx))
	for k, i := range idx {
		if level < 1 || !t.Valid(level, i) {
			return nil, fmt.Errorf("%w: level %d index %d", ErrBadNode, level, i)
		}
		out[k] = t.Children(level, i)
	}
	return out, nil
}

// ServeLeaves answers Peer.Leaves.
func (n *Node) ServeLeaves(with string, idx []int) ([]TileDigestList, error) {
	if !n.IsMember(with) {
		return nil, ErrUnknownPeer
	}
	if len(idx) > maxBatch {
		return nil, fmt.Errorf("%w: at most %d indexes per request", ErrBadNode, maxBatch)
	}
	tiles := n.SharedTiles(with)
	out := make([]TileDigestList, len(idx))
	for k, i := range idx {
		if i < 0 || i >= len(tiles) {
			return nil, fmt.Errorf("%w: leaf %d", ErrBadNode, i)
		}
		out[k] = TileDigestList{Tile: tiles[i], Digests: TileDigests(n.Local, tiles[i])}
	}
	return out, nil
}
