package replicate

import (
	"context"
	"errors"
	"fmt"
	"sort"

	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/store"
)

// TileQuerier is the part of a transport that reads every record a node
// holds in the tiles a box covers. The HTTP client implements it; a
// transport without it cannot coordinate box queries.
type TileQuerier interface {
	QueryReplica(ctx context.Context, node string, b ingest.BBox) ([]store.Record, error)
}

// ErrNoTileQuery means the coordinator's transport cannot query replicas.
var ErrNoTileQuery = errors.New("transport cannot query replicas by box")

// QueryResult is the merged answer to a box query.
type QueryResult struct {
	Events []ingest.Event `json:"events"` // newest revision of each match, latest origin time first
	Tiles  int            `json:"tiles"`  // tiles the box covers
	Nodes  []string       `json:"nodes"`  // owners asked, sorted
	// Replies counts the owners that answered.
	Replies int `json:"replies"`
}

// Query returns every event in box b with magnitude at least *minMag (all
// events, including those without a magnitude, when minMag is nil). It
// asks each owner of the covered tiles once, for all of its tiles in the
// box, and needs r answering owners for every tile (r = 0 uses
// c.Config.R); otherwise it fails with ErrQuorum.
//
// Replicas return whole tiles and the coordinator filters only after it
// has merged them, so a stale copy on one replica cannot pass the filter
// when the newest revision, held by another, has moved out of the box or
// dropped below minMag.
func (c *Coordinator) Query(ctx context.Context, b ingest.BBox, minMag *float64, r int) (QueryResult, error) {
	if r == 0 {
		r = c.Config.R
	}
	if r < 1 || r > c.Config.N {
		return QueryResult{}, fmt.Errorf("%w: read quorum %d, N=%d", ErrBadQuorum, r, c.Config.N)
	}
	if err := c.Config.Validate(); err != nil {
		return QueryResult{}, err
	}
	tiles := b.Tiles()
	res := QueryResult{Tiles: len(tiles)}
	// owners[i] are the replicas of tiles[i]; asked is their union.
	owners := make([][]string, len(tiles))
	asked := map[string]bool{}
	for i, t := range tiles {
		owners[i] = c.Ring.Owners(string(t), c.Config.N)
		if len(owners[i]) < r {
			return res, fmt.Errorf("%w: %d replicas on ring, need %d", ErrQuorum, len(owners[i]), r)
		}
		for _, n := range owners[i] {
			asked[n] = true
		}
	}
	for n := range asked {
		res.Nodes = append(res.Nodes, n)
	}
	sort.Strings(res.Nodes)

	var tq TileQuerier
	if len(res.Nodes) > 1 || (len(res.Nodes) == 1 && res.Nodes[0] != c.Self) {
		var ok bool
		if tq, ok = c.Transport.(TileQuerier); !ok {
			return res, ErrNoTileQuery
		}
	}
	type answer struct {
		node string
		recs []store.Record
		err  error
	}
	ch := make(chan answer, len(res.Nodes))
	set := b.TileSet()
	for _, n := range res.Nodes {
		go func(n string) {
			if n == c.Self {
				ch <- answer{node: n, recs: c.Local.InTiles(set)}
				return
			}
			qctx, cancel := context.WithTimeout(ctx, c.Config.Timeout)
			defer cancel()
			recs, err := tq.QueryReplica(qctx, n, b)
			ch <- answer{node: n, recs: recs, err: err}
		}(n)
	}
	answered := map[string]bool{}
	merged := store.New()
	var errs []error
	for range res.Nodes {
		var a answer
		select {
		case a = <-ch:
		case <-ctx.Done():
			return res, ctx.Err()
		}
		if a.err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", a.node, a.err))
			continue
		}
		answered[a.node] = true
		res.Replies++
		for _, rec := range a.recs {
			merged.Put(rec)
		}
	}
	for i, t := range tiles {
		got := 0
		for _, n := range owners[i] {
			if answered[n] {
				got++
			}
		}
		if got < r {
			err := fmt.Errorf("%w: query tile %s answered by %d of %d owners, need %d", ErrQuorum, t, got, len(owners[i]), r)
			if len(errs) > 0 {
				err = fmt.Errorf("%w: %w", err, errors.Join(errs...))
			}
			return res, err
		}
	}
	for _, rec := range merged.All() {
		ev := rec.Event
		if !b.Contains(ev.Lat, ev.Lon) {
			continue
		}
		if minMag != nil && (ev.Mag == nil || *ev.Mag < *minMag) {
			continue
		}
		res.Events = append(res.Events, ev)
	}
	sort.Slice(res.Events, func(i, j int) bool {
		if res.Events[i].Time != res.Events[j].Time {
			return res.Events[i].Time > res.Events[j].Time
		}
		return res.Events[i].ID < res.Events[j].ID
	})
	if res.Events == nil {
		res.Events = []ingest.Event{}
	}
	return res, nil
}
