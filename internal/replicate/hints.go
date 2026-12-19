package replicate

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/AadarshM17/quake-mesh/internal/store"
)

// DefaultMaxHints bounds the hints one coordinator keeps when no other limit
// is given.
const DefaultMaxHints = 10000

// Hints is a coordinator's hinted-handoff queue: records it could not deliver
// to a replica, kept per target node until that node answers again. It holds
// at most one hint per (target, event id), always the newest version, and at
// most Max hints in total. A hint that would go past the bound is dropped
// and counted; anti-entropy is what repairs those later. Hints live in
// memory, so a coordinator restart loses them.
type Hints struct {
	max int

	mu      sync.Mutex
	pending map[string]map[string]store.Record // target -> event id -> record
	size    int
	stats   HintStats
}

// HintStats is the hint section of GET /cluster/status.
type HintStats struct {
	Pending   int            `json:"pending"`   // hints waiting now
	Max       int            `json:"max"`       // bound on pending
	Stored    int            `json:"stored"`    // hints added (a newer version of a pending hint counts too)
	Delivered int            `json:"delivered"` // hints the target accepted
	Dropped   int            `json:"dropped"`   // hints refused because the queue was full
	ByTarget  map[string]int `json:"byTarget"`  // pending hints per target node
}

// NewHints returns a queue that holds at most max hints (DefaultMaxHints if
// max <= 0).
func NewHints(max int) *Hints {
	if max <= 0 {
		max = DefaultMaxHints
	}
	return &Hints{max: max, pending: map[string]map[string]store.Record{}}
}

// Add stores a hint that target missed r. It reports whether the hint is
// kept: false when the queue is full or a newer version is already pending.
func (h *Hints) Add(target string, r store.Record) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	byID := h.pending[target]
	if old, ok := byID[r.Event.ID]; ok {
		if !store.Newer(r, old) {
			return false
		}
		byID[r.Event.ID] = r
		h.stats.Stored++
		return true
	}
	if h.size >= h.max {
		h.stats.Dropped++
		return false
	}
	if byID == nil {
		byID = map[string]store.Record{}
		h.pending[target] = byID
	}
	byID[r.Event.ID] = r
	h.size++
	h.stats.Stored++
	return true
}

// Targets lists the nodes with pending hints, sorted.
func (h *Hints) Targets() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]string, 0, len(h.pending))
	for t := range h.pending {
		out = append(out, t)
	}
	sort.Strings(out)
	return out
}

// For returns target's pending hints sorted by event id.
func (h *Hints) For(target string) []store.Record {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]store.Record, 0, len(h.pending[target]))
	for _, r := range h.pending[target] {
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Event.ID < out[j].Event.ID })
	return out
}

// done removes the hint for r once target has it, unless a newer version
// was hinted while r was in flight.
func (h *Hints) done(target string, r store.Record) {
	h.mu.Lock()
	defer h.mu.Unlock()
	byID := h.pending[target]
	cur, ok := byID[r.Event.ID]
	if !ok || store.Newer(cur, r) {
		return
	}
	delete(byID, r.Event.ID)
	if len(byID) == 0 {
		delete(h.pending, target)
	}
	h.size--
	h.stats.Delivered++
}

// Stats returns the counters and the pending count per target.
func (h *Hints) Stats() HintStats {
	h.mu.Lock()
	defer h.mu.Unlock()
	s := h.stats
	s.Pending, s.Max = h.size, h.max
	s.ByTarget = map[string]int{}
	for t, byID := range h.pending {
		s.ByTarget[t] = len(byID)
	}
	return s
}

// DeliverHints tries to hand every pending hint to its target. A target that
// fails once is skipped for the rest of the pass, since it is most likely
// still down. It returns how many hints were delivered.
func (c *Coordinator) DeliverHints(ctx context.Context) int {
	if c.Hints == nil {
		return 0
	}
	n := 0
	for _, target := range c.Hints.Targets() {
		for _, r := range c.Hints.For(target) {
			if ctx.Err() != nil {
				return n
			}
			if err := c.put(ctx, target, r); err != nil {
				break
			}
			c.Hints.done(target, r)
			n++
		}
	}
	return n
}

// RunHandoff calls DeliverHints every interval until ctx is done.
func (c *Coordinator) RunHandoff(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			c.DeliverHints(ctx)
		}
	}
}

// Forget drops every pending hint for target and returns how many it
// dropped. It is for a node that left the ring: its tiles were handed to
// the new owners, so the hints have nowhere useful to go.
func (h *Hints) Forget(target string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := len(h.pending[target])
	delete(h.pending, target)
	h.size -= n
	return n
}
