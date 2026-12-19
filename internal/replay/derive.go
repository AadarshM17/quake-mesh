package replay

import (
	"sort"

	"github.com/AadarshM17/quake-mesh/internal/ingest"
)

// DerivedStep is how much older each derived version is than the next, in
// milliseconds of the updated time.
const DerivedStep = 1000

// Derive returns DERIVED data, not USGS data: for every event whose ids list
// names more than one network, one older single-network version per listed
// id, as if each network had reported the quake on its own before USGS merged
// the reports. The i-th id (in sorted order) gets id and ids set to that one
// id and an updated time i+1 steps of DerivedStep before the real event's;
// every other field is copied from the real event. The historical query only
// returns the latest revision of each event, so these stand in for the
// earlier revisions a live feed would have delivered.
func Derive(evs []ingest.Event) []ingest.Event {
	var out []ingest.Event
	for _, ev := range evs {
		if len(ev.IDs) < 2 {
			continue
		}
		for i, id := range ev.IDs {
			d := ev
			d.ID, d.IDs = id, []string{id}
			d.Updated = ev.Updated - int64(DerivedStep*(i+1))
			out = append(out, d)
		}
	}
	return out
}

// WithDerived returns evs plus Derive(evs) in replay order: origin time, then
// updated time, then id. A derived version has the origin time of its real
// event and an older updated time, so it is replayed just before it, and
// through the same tile's primary and worker.
func WithDerived(evs []ingest.Event) (all []ingest.Event, derived int) {
	d := Derive(evs)
	all = append(append(make([]ingest.Event, 0, len(evs)+len(d)), evs...), d...)
	sort.SliceStable(all, func(i, j int) bool {
		a, b := all[i], all[j]
		if a.Time != b.Time {
			return a.Time < b.Time
		}
		if a.Updated != b.Updated {
			return a.Updated < b.Updated
		}
		return a.ID < b.ID
	})
	return all, len(d)
}
