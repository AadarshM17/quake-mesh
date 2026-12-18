package replicate

import (
	"context"
	"sync"

	"github.com/AadarshM17/quake-mesh/internal/store"
)

// ReadRepair pushes the newest record a quorum read saw to the replicas that
// answered with an older copy or none. Repairs run in the background after
// the read has returned, so they add no latency to it. The replies that
// arrive after the quorum are still collected and repaired too.
type ReadRepair struct {
	mu    sync.Mutex
	stats RepairStats
	wg    sync.WaitGroup
}

// RepairStats is the read-repair section of GET /cluster/status.
type RepairStats struct {
	Reads    int `json:"reads"`    // quorum reads that found at least one stale or missing replica
	Repaired int `json:"repaired"` // repair writes a replica accepted
	Failed   int `json:"failed"`   // repair writes that failed
}

// NewReadRepair returns an empty repairer.
func NewReadRepair() *ReadRepair { return &ReadRepair{} }

// Stats returns a copy of the counters.
func (rr *ReadRepair) Stats() RepairStats {
	rr.mu.Lock()
	defer rr.mu.Unlock()
	return rr.stats
}

// Wait blocks until every repair started so far has finished.
func (rr *ReadRepair) Wait() { rr.wg.Wait() }

func (rr *ReadRepair) count(reads, ok, failed int) {
	rr.mu.Lock()
	defer rr.mu.Unlock()
	rr.stats.Reads += reads
	rr.stats.Repaired += ok
	rr.stats.Failed += failed
}

// stale reports whether a replica's reply is behind newest.
func stale(rp reply, newest store.Record) bool {
	return !rp.found || store.Newer(newest, rp.rec)
}

// repair runs after a quorum read returned. seen holds the successful
// replies so far, late delivers the remaining `left` replies. Every replica
// that replied is brought up to the newest record seen across all replies;
// a late reply newer than the read's answer makes the earlier replicas
// stale and they are repaired again with it.
func (c *Coordinator) repair(seen []reply, late <-chan reply, left int) {
	rr := c.Repair
	defer rr.wg.Done()
	var newest store.Record
	found := false
	for _, rp := range seen {
		if rp.found && (!found || store.Newer(rp.rec, newest)) {
			newest, found = rp.rec, true
		}
	}
	ctx := context.Background()
	var ok, failed int
	touched := false
	push := func(rps []reply) {
		for _, rp := range rps {
			if !stale(rp, newest) {
				continue
			}
			touched = true
			if err := c.put(ctx, rp.node, newest); err != nil {
				failed++
				continue
			}
			ok++
		}
	}
	if found {
		push(seen)
	}
	for ; left > 0; left-- {
		rp := <-late
		if rp.err != nil {
			continue
		}
		if rp.found && (!found || store.Newer(rp.rec, newest)) {
			// Everyone who answered before holds an older copy now.
			newest, found = rp.rec, true
			push(seen)
		} else if found {
			push([]reply{rp})
		}
		seen = append(seen, rp)
	}
	reads := 0
	if touched {
		reads = 1
	}
	rr.count(reads, ok, failed)
}
