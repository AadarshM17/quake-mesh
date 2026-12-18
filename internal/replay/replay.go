// Package replay feeds a saved USGS extract into a cluster in origin-time
// order. Each event is written through the primary owner of its tile, the
// node that would poll USGS for that tile in live mode.
package replay

import (
	"context"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/ring"
)

// Load parses a GeoJSON file and returns its events sorted by origin time,
// then id.
func Load(path string) ([]ingest.Event, []ingest.Skip, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	defer f.Close()
	evs, skips, err := ingest.ParseFeatureCollection(f)
	if err != nil {
		return nil, nil, err
	}
	sort.SliceStable(evs, func(i, j int) bool {
		if evs[i].Time != evs[j].Time {
			return evs[i].Time < evs[j].Time
		}
		return evs[i].ID < evs[j].ID
	})
	return evs, skips, nil
}

// WriteFunc writes ev through the given node.
type WriteFunc func(ctx context.Context, node string, ev ingest.Event) error

// Report summarises a replay.
type Report struct {
	Events  int             `json:"events"`
	Failed  int             `json:"failed"`
	PerNode map[string]int  `json:"perNode"` // events written through each primary
	Elapsed time.Duration   `json:"elapsed"`
	Errors  []error         `json:"-"`
	Latency []time.Duration `json:"-"` // one per successful write, in completion order
}

// Run writes every event through its tile's primary with the given number of
// concurrent workers. Events of the same tile are always handled by the same
// worker in input order, so revisions of one event are not reordered.
func Run(ctx context.Context, evs []ingest.Event, rg *ring.Ring, workers int, write WriteFunc) Report {
	if workers < 1 {
		workers = 1
	}
	rep := Report{Events: len(evs), PerNode: map[string]int{}}
	queues := make([]chan ingest.Event, workers)
	for i := range queues {
		queues[i] = make(chan ingest.Event, 64)
	}
	var mu sync.Mutex
	var wg sync.WaitGroup
	start := time.Now()
	for _, q := range queues {
		wg.Add(1)
		go func(q chan ingest.Event) {
			defer wg.Done()
			for ev := range q {
				node := rg.Primary(string(ev.Tile))
				t0 := time.Now()
				err := write(ctx, node, ev)
				d := time.Since(t0)
				mu.Lock()
				if err != nil {
					rep.Failed++
					rep.Errors = append(rep.Errors, err)
				} else {
					rep.PerNode[node]++
					rep.Latency = append(rep.Latency, d)
				}
				mu.Unlock()
			}
		}(q)
	}
feed:
	for _, ev := range evs {
		q := queues[ring.Hash(string(ev.Tile))%uint64(workers)]
		select {
		case q <- ev:
		case <-ctx.Done():
			break feed
		}
	}
	for _, q := range queues {
		close(q)
	}
	wg.Wait()
	rep.Elapsed = time.Since(start)
	return rep
}
