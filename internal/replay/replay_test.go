package replay

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/ring"
)

const fixture = "../../testdata/usgs_2024-01_m2.5_first1000.geojson"

func TestLoadSortsByOriginTime(t *testing.T) {
	evs, skips, err := Load(fixture)
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 1000 || len(skips) != 0 {
		t.Fatalf("events=%d skips=%d", len(evs), len(skips))
	}
	for i := 1; i < len(evs); i++ {
		if evs[i].Time < evs[i-1].Time {
			t.Fatalf("event %d out of order", i)
		}
	}
	// 2024-01-01T00:03:15.140Z, the first M2.5+ event of the month in the extract.
	if evs[0].ID != "pr71435948" || evs[0].Time != 1704067395140 {
		t.Fatalf("first = %s @ %d", evs[0].ID, evs[0].Time)
	}
	if _, _, err := Load("does-not-exist.geojson"); err == nil {
		t.Fatal("expected error for missing file")
	}
}

func TestRunRoutesToPrimaryAndKeepsTileOrder(t *testing.T) {
	rg := ring.New(64, "n1", "n2", "n3")
	var evs []ingest.Event
	tiles := []ingest.Tile{"37_137", "19_-156", "0_0"}
	for i := 0; i < 30; i++ {
		evs = append(evs, ingest.Event{ID: string(rune('a'+i%26)) + string(rune('0'+i/26)), Time: int64(i), Tile: tiles[i%3]})
	}
	var mu sync.Mutex
	seen := map[ingest.Tile][]int64{}
	rep := Run(context.Background(), evs, rg, 4, func(_ context.Context, node string, ev ingest.Event) error {
		if node != rg.Primary(string(ev.Tile)) {
			t.Errorf("%s written through %s, not its primary", ev.ID, node)
		}
		mu.Lock()
		seen[ev.Tile] = append(seen[ev.Tile], ev.Time)
		mu.Unlock()
		return nil
	})
	if rep.Events != 30 || rep.Failed != 0 || len(rep.Latency) != 30 {
		t.Fatalf("report %+v", rep)
	}
	total := 0
	for _, n := range rep.PerNode {
		total += n
	}
	if total != 30 {
		t.Fatalf("per-node counts sum to %d", total)
	}
	for tile, times := range seen {
		if len(times) != 10 {
			t.Fatalf("tile %s got %d events", tile, len(times))
		}
		for i := 1; i < len(times); i++ {
			if times[i] < times[i-1] {
				t.Fatalf("tile %s reordered: %v", tile, times)
			}
		}
	}
}

func TestRunCountsFailures(t *testing.T) {
	rg := ring.New(8, "n1")
	evs := []ingest.Event{{ID: "a", Tile: "0_0"}, {ID: "b", Tile: "0_0"}, {ID: "c", Tile: "1_1"}}
	rep := Run(context.Background(), evs, rg, 2, func(_ context.Context, _ string, ev ingest.Event) error {
		if ev.ID == "b" {
			return errors.New("boom")
		}
		return nil
	})
	if rep.Failed != 1 || rep.PerNode["n1"] != 2 || len(rep.Errors) != 1 {
		t.Fatalf("report %+v", rep)
	}
}
