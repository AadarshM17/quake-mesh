package replay

import (
	"sort"

	"github.com/AadarshM17/quake-mesh/internal/ingest"
)

// Quakes groups records into quakes: two records belong to the same quake
// when they share any network id, directly or through other records (the
// same rule the store folds by). It maps every id that appears in evs, as
// an event id or in an ids list, to a group number, and returns the number
// of groups.
func Quakes(evs []ingest.Event) (group map[string]int, n int) {
	parent := map[string]string{}
	var find func(string) string
	find = func(x string) string {
		p, ok := parent[x]
		if !ok {
			parent[x] = x
			return x
		}
		if p == x {
			return x
		}
		r := find(p)
		parent[x] = r
		return r
	}
	union := func(a, b string) {
		ra, rb := find(a), find(b)
		if ra == rb {
			return
		}
		if ra > rb {
			ra, rb = rb, ra
		}
		parent[rb] = ra
	}
	for _, ev := range evs {
		find(ev.ID)
		for _, id := range ev.IDs {
			union(ev.ID, id)
		}
	}
	roots := map[string]int{}
	ids := make([]string, 0, len(parent))
	for id := range parent {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	group = make(map[string]int, len(ids))
	for _, id := range ids {
		r := find(id)
		g, ok := roots[r]
		if !ok {
			g = len(roots)
			roots[r] = g
		}
		group[id] = g
	}
	return group, len(roots)
}

// Dups counts duplicate records: records beyond the first for a quake.
type Dups struct {
	Records    int // records
	Quakes     int // distinct quakes among them
	Duplicates int // Records - Quakes
}

// Rate is the share of records that duplicate another record's quake.
func (d Dups) Rate() float64 {
	if d.Records == 0 {
		return 0
	}
	return float64(d.Duplicates) / float64(d.Records)
}

// WithoutMerging counts what a store keyed by event id alone, with no id
// merging, would hold after the writes evs: one record per distinct event
// id, and as duplicates every record whose quake already has one.
func WithoutMerging(evs []ingest.Event) Dups {
	group, _ := Quakes(evs)
	ids := map[string]bool{}
	quakes := map[int]bool{}
	for _, ev := range evs {
		ids[ev.ID] = true
		quakes[group[ev.ID]] = true
	}
	return Dups{Records: len(ids), Quakes: len(quakes), Duplicates: len(ids) - len(quakes)}
}

// Held counts duplicates among the records one store holds, using group
// (from Quakes over everything written) to tell which quake each record is.
// A record is placed by its own id, or by any of its ids when its own id
// was never written.
func Held(recs []ingest.Event, group map[string]int) Dups {
	quakes := map[int]bool{}
	for _, ev := range recs {
		g, ok := group[ev.ID]
		for _, id := range ev.IDs {
			if ok {
				break
			}
			g, ok = group[id]
		}
		if !ok {
			g = -1 - len(quakes) // unknown record: a quake of its own
		}
		quakes[g] = true
	}
	return Dups{Records: len(recs), Quakes: len(quakes), Duplicates: len(recs) - len(quakes)}
}
