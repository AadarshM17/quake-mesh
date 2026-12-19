// Package rebalance keeps the ring in step with gossip membership and hands
// off the records of tiles whose owner set changed.
//
// A change runs in two steps. First the ring is switched to the new member
// list under the cluster's write gate, so no write routed by the old ring is
// still in flight afterwards. Then every live node walks the tiles whose N
// owners changed and that it holds records for: it sends those records to
// each owner the tile gained, and once all of them acknowledged, drops the
// tile if it is no longer an owner itself. Every surviving old owner sends,
// so a tile reaches its new owner even if one sender fails; the LWW store
// makes the duplicates harmless.
package rebalance

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/AadarshM17/quake-mesh/internal/gossip"
	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/replicate"
	"github.com/AadarshM17/quake-mesh/internal/ring"
	"github.com/AadarshM17/quake-mesh/internal/store"
)

// Members returns the ids a gossip view puts on the ring: every member that
// is not dead, sorted. Suspects stay on the ring, so a false suspicion that
// is refuted a round later moves no data.
func Members(view []gossip.Member) []string {
	var out []string
	for _, m := range view {
		if m.State != gossip.Dead {
			out = append(out, m.ID)
		}
	}
	sort.Strings(out)
	return out
}

// Move is one tile whose owner set changed.
type Move struct {
	Tile   ingest.Tile
	Before []string // owners on the old ring, primary first
	After  []string // owners on the new ring
	Gained []string // in After but not Before
}

// Diff lists the tiles, in the order given, whose n owners differ between
// the two rings. The order of owners counts only as a set: a tile whose
// primary changed but whose owner set did not needs no records moved.
func Diff(before, after *ring.Ring, n int, tiles []ingest.Tile) []Move {
	var out []Move
	for _, t := range tiles {
		b := before.Owners(string(t), n)
		a := after.Owners(string(t), n)
		var gained []string
		for _, o := range a {
			if !contains(b, o) {
				gained = append(gained, o)
			}
		}
		if len(gained) == 0 && len(a) == len(b) {
			continue
		}
		out = append(out, Move{Tile: t, Before: b, After: a, Gained: gained})
	}
	return out
}

// sends reports whether node sends mv's records: every live old owner
// does. A node holding a stale copy without being an old owner does not.
func sends(mv Move, node string) bool { return contains(mv.Before, node) }

func contains(xs []string, x string) bool {
	for _, y := range xs {
		if y == x {
			return true
		}
	}
	return false
}

// Holder is a live node that takes part in a handoff: its local store and
// its transport to the other nodes.
type Holder struct {
	ID        string
	Store     *store.Store
	Transport replicate.Transport
	// Hints, if set, loses its pending hints for removed members.
	Hints *replicate.Hints
}

// Report is what one membership change did.
type Report struct {
	Added      []string      `json:"added"`
	Removed    []string      `json:"removed"`
	Tiles      int           `json:"tiles"`      // tiles on the ring (64,800)
	MovedTiles int           `json:"movedTiles"` // tiles whose owner set changed
	DataTiles  int           `json:"dataTiles"`  // moved tiles some live node held records for
	Sent       int           `json:"sent"`       // records sent to owners a tile gained
	Failed     int           `json:"failed"`     // sends that failed; their tile is not dropped
	Dropped    int           `json:"dropped"`    // records removed from nodes that no longer own their tile
	HintsGone  int           `json:"hintsGone"`  // pending hints dropped for removed members
	Elapsed    time.Duration `json:"elapsed"`
}

// Stats adds up every change a Rebalancer made.
type Stats struct {
	Changes    int `json:"changes"`
	MovedTiles int `json:"movedTiles"`
	Sent       int `json:"sent"`
	Failed     int `json:"failed"`
	Dropped    int `json:"dropped"`
}

// Rebalancer applies membership changes to a ring shared by the
// coordinators that hold Gate.
type Rebalancer struct {
	Ring    *ring.Ring
	N       int
	Gate    *replicate.Gate
	Timeout time.Duration // per send (default 2s)

	mu    sync.Mutex // one change at a time
	smu   sync.Mutex
	stats Stats
}

// Stats returns the totals so far.
func (rb *Rebalancer) Stats() Stats {
	rb.smu.Lock()
	defer rb.smu.Unlock()
	return rb.stats
}

// ErrNoMembers refuses a change that would empty the ring.
var ErrNoMembers = errors.New("rebalance: empty member list")

// Apply makes members the ring's member list and hands off the tiles whose
// owners changed. holders are the live nodes; a removed node is gone and
// takes no part. An unchanged member list returns an empty report.
func (rb *Rebalancer) Apply(ctx context.Context, members []string, holders []Holder) (Report, error) {
	if len(members) == 0 {
		return Report{}, ErrNoMembers
	}
	rb.mu.Lock()
	defer rb.mu.Unlock()
	start := time.Now()
	var before *ring.Ring
	var rep Report
	change := func() {
		before = rb.Ring.Clone()
		rep.Added, rep.Removed = rb.Ring.SetMembers(members)
	}
	if rb.Gate != nil {
		rb.Gate.Change(change)
	} else {
		change()
	}
	if rep.Added == nil && rep.Removed == nil {
		return rep, nil
	}
	tiles := ingest.AllTiles()
	moves := Diff(before, rb.Ring, rb.N, tiles)
	rep.Tiles, rep.MovedTiles = len(tiles), len(moves)

	timeout := rb.Timeout
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	var mu sync.Mutex
	held := map[ingest.Tile]bool{}
	var wg sync.WaitGroup
	for _, h := range holders {
		wg.Add(1)
		go func(h Holder) {
			defer wg.Done()
			var sent, failed, dropped, gone int
			var mine []ingest.Tile
			for _, mv := range moves {
				recs := h.Store.Tile(mv.Tile)
				if len(recs) == 0 {
					continue
				}
				mine = append(mine, mv.Tile)
				ok := true
				for _, to := range mv.Gained {
					if to == h.ID || !sends(mv, h.ID) {
						continue
					}
					for _, r := range recs {
						pctx, cancel := context.WithTimeout(ctx, timeout)
						err := h.Transport.PutReplica(pctx, to, r)
						cancel()
						if err != nil {
							failed++
							ok = false
							continue
						}
						sent++
					}
				}
				if ok && !contains(mv.After, h.ID) {
					dropped += h.Store.DropTile(mv.Tile)
				}
			}
			if h.Hints != nil {
				for _, m := range rep.Removed {
					gone += h.Hints.Forget(m)
				}
			}
			mu.Lock()
			rep.Sent += sent
			rep.Failed += failed
			rep.Dropped += dropped
			rep.HintsGone += gone
			for _, t := range mine {
				held[t] = true
			}
			mu.Unlock()
		}(h)
	}
	wg.Wait()
	rep.DataTiles = len(held)
	rep.Elapsed = time.Since(start)
	rb.smu.Lock()
	rb.stats.Changes++
	rb.stats.MovedTiles += rep.MovedTiles
	rb.stats.Sent += rep.Sent
	rb.stats.Failed += rep.Failed
	rb.stats.Dropped += rep.Dropped
	rb.smu.Unlock()
	var err error
	if rep.Failed > 0 {
		err = fmt.Errorf("rebalance: %d of %d sends failed", rep.Failed, rep.Failed+rep.Sent)
	}
	return rep, err
}
