// Package antientropy brings co-replicas back in line in the background
// without scanning every record. Two nodes that share tiles each build a
// Merkle tree over those tiles from (id, updated, origin) digests, compare the
// trees top-down, and exchange only the records whose digests differ in the
// tiles whose leaves differ.
package antientropy

import (
	"encoding/binary"
	"hash/fnv"

	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/store"
)

// Fanout is the number of children of each inner tree node.
const Fanout = 16

// Digest identifies one version of a record: the fields the LWW order uses.
type Digest struct {
	ID      string `json:"id"`
	Updated int64  `json:"updated"`
	Origin  string `json:"origin"`
}

// DigestOf returns r's digest.
func DigestOf(r store.Record) Digest {
	return Digest{ID: r.Event.ID, Updated: r.Event.Updated, Origin: r.Origin}
}

// newer reports whether a wins over b in store.Newer's order.
func newer(a, b Digest) bool {
	if a.Updated != b.Updated {
		return a.Updated > b.Updated
	}
	if a.Origin != b.Origin {
		return a.Origin > b.Origin
	}
	return a.ID > b.ID
}

// TileDigests returns the digests of st's records in tile t, sorted by id.
func TileDigests(st *store.Store, t ingest.Tile) []Digest {
	recs := st.Tile(t)
	out := make([]Digest, len(recs))
	for i, r := range recs {
		out[i] = DigestOf(r)
	}
	return out
}

// leafHash hashes a tile's sorted digests. An empty tile hashes to 0, so the
// many empty tiles cost nothing to compare.
func leafHash(ds []Digest) uint64 {
	if len(ds) == 0 {
		return 0
	}
	h := fnv.New64a()
	var b [8]byte
	for _, d := range ds {
		h.Write([]byte(d.ID))
		h.Write([]byte{0})
		binary.BigEndian.PutUint64(b[:], uint64(d.Updated))
		h.Write(b[:])
		h.Write([]byte(d.Origin))
		h.Write([]byte{0})
	}
	return h.Sum64()
}

// innerHash hashes a node's children; all-zero children hash to 0.
func innerHash(children []uint64) uint64 {
	zero := true
	for _, c := range children {
		zero = zero && c == 0
	}
	if zero {
		return 0
	}
	h := fnv.New64a()
	var b [8]byte
	for _, c := range children {
		binary.BigEndian.PutUint64(b[:], c)
		h.Write(b[:])
	}
	return h.Sum64()
}

// Tree is a Merkle tree with one leaf per tile, in the order of Tiles.
// levels[0] holds the leaves and the last level holds the root.
type Tree struct {
	Tiles  []ingest.Tile
	levels [][]uint64
}

// Build hashes st's records in tiles into a tree. It reads the store once,
// so the tree is one snapshot, and costs O(records + tiles).
func Build(st *store.Store, tiles []ingest.Tile) *Tree {
	byTile := map[ingest.Tile][]Digest{}
	for _, r := range st.All() { // sorted by id, so each tile's list is too
		byTile[r.Event.Tile] = append(byTile[r.Event.Tile], DigestOf(r))
	}
	leaves := make([]uint64, len(tiles))
	for i, t := range tiles {
		leaves[i] = leafHash(byTile[t])
	}
	tr := &Tree{Tiles: tiles, levels: [][]uint64{leaves}}
	for cur := leaves; len(cur) > 1; {
		next := make([]uint64, (len(cur)+Fanout-1)/Fanout)
		for i := range next {
			next[i] = innerHash(cur[i*Fanout : min((i+1)*Fanout, len(cur))])
		}
		tr.levels = append(tr.levels, next)
		cur = next
	}
	return tr
}

// Root is the root hash; 0 means every tile is empty.
func (t *Tree) Root() uint64 {
	top := t.levels[len(t.levels)-1]
	if len(top) == 0 {
		return 0
	}
	return top[0]
}

// Height is the root's level; leaves are level 0.
func (t *Tree) Height() int { return len(t.levels) - 1 }

// Leaves is the number of leaves (tiles).
func (t *Tree) Leaves() int { return len(t.levels[0]) }

// Valid reports whether node i exists at level.
func (t *Tree) Valid(level, i int) bool {
	return level >= 0 && level < len(t.levels) && i >= 0 && i < len(t.levels[level])
}

// Children returns the hashes of node (level, i)'s children, which sit at
// level-1 with indexes i*Fanout and up. It returns nil for a leaf or a node
// that does not exist.
func (t *Tree) Children(level, i int) []uint64 {
	if level < 1 || !t.Valid(level, i) {
		return nil
	}
	below := t.levels[level-1]
	return below[i*Fanout : min((i+1)*Fanout, len(below))]
}
