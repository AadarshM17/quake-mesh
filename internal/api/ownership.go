package api

import (
	"sync"

	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/ring"
)

// TileShare is how many of the 64,800 tiles a member owns on the ring.
type TileShare struct {
	Primary int `json:"primary"` // tiles it is first owner of, and polls
	Owned   int `json:"owned"`   // tiles it holds a replica of (any of the N owners)
}

// ownershipCache keeps per-member tile counts for one ring version.
// Counting walks every tile on the ring (64,800 lookups), so status
// recomputes only when the ring's version moves.
type ownershipCache struct {
	mu      sync.Mutex
	valid   bool
	version uint64
	n       int
	shares  map[string]TileShare
}

// get returns the ring version the counts belong to and a copy of the
// counts, recomputing them on a snapshot of the ring if its version or n
// changed since the last call.
func (c *ownershipCache) get(rg *ring.Ring, n int) (uint64, map[string]TileShare) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.valid || c.n != n || c.version != rg.Version() {
		snap := rg.Clone() // counts and version from one membership state
		c.shares = countOwnership(snap, n)
		c.version, c.n, c.valid = snap.Version(), n, true
	}
	out := make(map[string]TileShare, len(c.shares))
	for k, v := range c.shares {
		out[k] = v
	}
	return c.version, out
}

// countOwnership counts, for every member, the tiles it is primary for and
// the tiles among whose n owners it is.
func countOwnership(rg *ring.Ring, n int) map[string]TileShare {
	out := map[string]TileShare{}
	for _, m := range rg.Members() {
		out[m] = TileShare{}
	}
	for _, t := range ingest.AllTiles() {
		for i, o := range rg.Owners(string(t), n) {
			s := out[o]
			if i == 0 {
				s.Primary++
			}
			s.Owned++
			out[o] = s
		}
	}
	return out
}
