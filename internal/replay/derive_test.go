package replay

import (
	"reflect"
	"testing"

	"github.com/AadarshM17/quake-mesh/internal/ingest"
)

func TestDeriveSingleNetworkVersions(t *testing.T) {
	ev := ingest.Event{ID: "us7000lvjc", IDs: []string{"at00s6m3aq", "pt24001001", "us7000lvjc"},
		Time: 50, Updated: 10_000, Place: "Noto", Tile: "37_137"}
	solo := ingest.Event{ID: "nc1", IDs: []string{"nc1"}, Time: 40, Updated: 9_000}
	got := Derive([]ingest.Event{solo, ev})
	if len(got) != 3 {
		t.Fatalf("derived %d versions, want 3", len(got))
	}
	for i, d := range got {
		id := ev.IDs[i]
		if d.ID != id || !reflect.DeepEqual(d.IDs, []string{id}) {
			t.Errorf("version %d: id %s ids %v", i, d.ID, d.IDs)
		}
		if want := ev.Updated - int64(DerivedStep*(i+1)); d.Updated != want {
			t.Errorf("version %d: updated %d, want %d", i, d.Updated, want)
		}
		if d.Time != ev.Time || d.Place != ev.Place || d.Tile != ev.Tile {
			t.Errorf("version %d: other fields not copied: %+v", i, d)
		}
	}
	if !reflect.DeepEqual(ev.IDs, []string{"at00s6m3aq", "pt24001001", "us7000lvjc"}) {
		t.Fatalf("Derive changed its input: %v", ev.IDs)
	}

	all, n := WithDerived([]ingest.Event{solo, ev})
	if n != 3 || len(all) != 5 {
		t.Fatalf("WithDerived: %d events, %d derived", len(all), n)
	}
	// Oldest first within one origin time; the real event comes last.
	order := []string{"nc1", "us7000lvjc", "pt24001001", "at00s6m3aq", "us7000lvjc"}
	for i, e := range all {
		if e.ID != order[i] {
			t.Fatalf("position %d: %s, want %s", i, e.ID, order[i])
		}
	}
	if all[4].Updated != ev.Updated {
		t.Fatal("the real event must be replayed last")
	}
}

func TestDeriveOnFixture(t *testing.T) {
	evs, _, err := Load(fixture)
	if err != nil {
		t.Fatal(err)
	}
	multi := 0
	for _, ev := range evs {
		if len(ev.IDs) > 1 {
			multi++
		}
	}
	all, n := WithDerived(evs)
	// Counted from the committed extract: 299 events list more than one
	// network id, 620 ids between them.
	if multi != 299 || n != 620 || len(all) != 1620 {
		t.Fatalf("multi-network events %d, derived %d, total %d", multi, n, len(all))
	}
}
