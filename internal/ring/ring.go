// Package ring is a consistent-hash ring with virtual nodes. It assigns each
// key (a tile name) an ordered list of distinct owner nodes: the first is the
// primary, which polls USGS for the tile, and the rest are replicas.
package ring

import (
	"hash/fnv"
	"sort"
	"strconv"
	"sync"
)

// Ring is safe for concurrent use.
type Ring struct {
	mu     sync.RWMutex
	vnodes int
	points []point
	nodes  map[string]bool
	// version counts rebuilds: it starts at 1 and goes up by one on every
	// membership change, so callers can cache anything derived from the
	// ring's ownership and recompute it only when the version moves.
	version uint64
}

type point struct {
	hash uint64
	node string
}

// New builds a ring with vnodes virtual nodes per member.
func New(vnodes int, members ...string) *Ring {
	if vnodes < 1 {
		vnodes = 1
	}
	r := &Ring{vnodes: vnodes, nodes: map[string]bool{}}
	for _, m := range members {
		r.nodes[m] = true
	}
	r.rebuild()
	return r
}

// Hash is FNV-1a followed by the splitmix64 finaliser. FNV alone clusters
// strings that differ only in their last characters ("n1#1", "n1#2"), which
// would bunch a node's virtual points together.
func Hash(s string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(s))
	x := h.Sum64()
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

func (r *Ring) rebuild() {
	pts := make([]point, 0, len(r.nodes)*r.vnodes)
	for n := range r.nodes {
		for i := 0; i < r.vnodes; i++ {
			pts = append(pts, point{Hash(n + "#" + strconv.Itoa(i)), n})
		}
	}
	sort.Slice(pts, func(i, j int) bool {
		if pts[i].hash != pts[j].hash {
			return pts[i].hash < pts[j].hash
		}
		return pts[i].node < pts[j].node
	})
	r.points = pts
	r.version++
}

// Version is the number of membership states this ring has had: 1 after
// New, plus one for every Add, Remove or SetMembers that changed the
// members. Two rings built from the same member list in the same way
// report the same version.
func (r *Ring) Version() uint64 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.version
}

// Add puts a member on the ring. Adding an existing member is a no-op.
func (r *Ring) Add(node string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.nodes[node] {
		return
	}
	r.nodes[node] = true
	r.rebuild()
}

// Remove takes a member off the ring.
func (r *Ring) Remove(node string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.nodes[node] {
		return
	}
	delete(r.nodes, node)
	r.rebuild()
}

// Members returns the sorted member list.
func (r *Ring) Members() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.nodes))
	for n := range r.nodes {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

// Owners returns up to n distinct nodes for key, walking clockwise from the
// key's hash. The first node is the primary.
func (r *Ring) Owners(key string, n int) []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if n > len(r.nodes) {
		n = len(r.nodes)
	}
	if n <= 0 || len(r.points) == 0 {
		return nil
	}
	h := Hash(key)
	i := sort.Search(len(r.points), func(i int) bool { return r.points[i].hash >= h })
	out := make([]string, 0, n)
	seen := make(map[string]bool, n)
	for k := 0; len(out) < n && k < len(r.points); k++ {
		p := r.points[(i+k)%len(r.points)]
		if !seen[p.node] {
			seen[p.node] = true
			out = append(out, p.node)
		}
	}
	return out
}

// Primary returns the first owner of key, or "" for an empty ring.
func (r *Ring) Primary(key string) string {
	o := r.Owners(key, 1)
	if len(o) == 0 {
		return ""
	}
	return o[0]
}

// Clone returns an independent copy of the ring, for example to compare
// ownership before and after a membership change.
func (r *Ring) Clone() *Ring {
	r.mu.RLock()
	defer r.mu.RUnlock()
	c := &Ring{vnodes: r.vnodes, nodes: make(map[string]bool, len(r.nodes)), version: r.version}
	for n := range r.nodes {
		c.nodes[n] = true
	}
	c.points = append([]point(nil), r.points...)
	return c
}

// SetMembers replaces the member list in one step and returns the members
// it added and removed, each sorted.
func (r *Ring) SetMembers(members []string) (added, removed []string) {
	want := make(map[string]bool, len(members))
	for _, m := range members {
		want[m] = true
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for m := range want {
		if !r.nodes[m] {
			added = append(added, m)
		}
	}
	for m := range r.nodes {
		if !want[m] {
			removed = append(removed, m)
		}
	}
	if len(added) == 0 && len(removed) == 0 {
		return nil, nil
	}
	sort.Strings(added)
	sort.Strings(removed)
	r.nodes = want
	r.rebuild()
	return added, removed
}
