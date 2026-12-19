package scenario

// The measurements a scenario takes of the cluster: membership agreement,
// hint deliveries, divergence across owners, Merkle-root mismatches and the
// final check of every write.

import (
	"context"
	"fmt"

	"github.com/AadarshM17/quake-mesh/internal/gossip"
	"github.com/AadarshM17/quake-mesh/internal/ingest"
)

func (s *sim) allAlive() bool {
	for _, n := range s.cl.Nodes {
		for _, m := range n.Gossip.Members() {
			if m.State != gossip.Alive {
				return false
			}
		}
	}
	return true
}

func (s *sim) hintsDelivered() int {
	d := 0
	for _, n := range s.cl.Nodes {
		d += n.Coord.Hints.Stats().Delivered
	}
	return d
}

// divergent counts written events whose N owners do not all hold the same
// version from the same origin.
func (s *sim) divergent() int {
	d := 0
	for _, evs := range [][]ingest.Event{s.acked, s.fail} {
		for _, ev := range evs {
			var first string
			for i, o := range s.cl.Ring.Owners(string(ev.Tile), s.cfg.Quorum.N) {
				key := "missing"
				if r, ok := s.cl.Node(o).Store.Get(ev.ID); ok {
					key = fmt.Sprintf("%d|%s", r.Event.Updated, r.Origin)
				}
				if i == 0 {
					first = key
				} else if key != first {
					d++
					break
				}
			}
		}
	}
	return d
}

// rootMismatches compares, for every pair of nodes that share tiles, the
// two Merkle roots over those tiles.
func (s *sim) rootMismatches() (differ, pairs int) {
	for i, a := range s.ids {
		for _, b := range s.ids[i+1:] {
			na, nb := s.cl.Node(a), s.cl.Node(b)
			if len(na.AE.SharedTiles(b)) == 0 {
				continue
			}
			pairs++
			if na.AE.Tree(b).Root() != nb.AE.Tree(a).Root() {
				differ++
			}
		}
	}
	return differ, pairs
}

// verify reads every acknowledged write through a quorum read, rotating
// over the nodes, and checks every owner's copy.
func (s *sim) verify(ctx context.Context) {
	for i, ev := range s.acked {
		n := s.cl.Nodes[i%len(s.cl.Nodes)]
		rr, err := s.cl.Client.ReadEvent(ctx, n.URL, ev.Tile, ev.ID)
		if err != nil || !rr.Found || rr.Record.Event.Updated < ev.Updated {
			s.res.Lost++
		}
		for _, o := range s.cl.Ring.Owners(string(ev.Tile), s.cfg.Quorum.N) {
			if r, ok := s.cl.Node(o).Store.Get(ev.ID); !ok || r.Event.Updated < ev.Updated {
				s.res.UnderReplicated++
				break
			}
		}
	}
	for _, ev := range s.fail {
		for _, o := range s.cl.Ring.Owners(string(ev.Tile), s.cfg.Quorum.N) {
			if _, ok := s.cl.Node(o).Store.Get(ev.ID); ok {
				s.res.FailedLanded++
				break
			}
		}
	}
}
