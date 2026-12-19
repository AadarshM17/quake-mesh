package replicate

import "sync"

// Gate orders quorum writes against ring changes. A write holds the gate
// from the moment it reads the tile's owners from the ring until every
// owner's put has finished, including the puts that complete after the
// write returned. Change waits for those writes, blocks new ones while it
// runs, and lets them go once the ring is updated. So after Change returns,
// no write is still sending to the owners of the old ring, and a handoff
// that copies records from old to new owners sees every write that was
// routed by the old ring.
//
// One Gate is shared by every coordinator of an in-process cluster. Read
// repair, hinted handoff and anti-entropy do not hold it: they can leave an
// extra copy on a node that no longer owns a tile, which costs space but
// never a missing copy.
type Gate struct {
	mu sync.RWMutex
}

// Change runs f with no write in flight.
func (g *Gate) Change(f func()) {
	g.mu.Lock()
	defer g.mu.Unlock()
	f()
}

// Wait returns once every write that started before the call has finished
// all of its puts.
func (g *Gate) Wait() { g.Change(func() {}) }

func (g *Gate) enter() func() {
	if g == nil {
		return func() {}
	}
	g.mu.RLock()
	return g.mu.RUnlock
}
