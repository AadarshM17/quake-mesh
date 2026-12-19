package replay

import (
	"testing"

	"github.com/AadarshM17/quake-mesh/internal/ingest"
)

func ev(id string, ids ...string) ingest.Event {
	return ingest.Event{ID: id, IDs: append([]string{id}, ids...)}
}

// Records join a quake through any shared id, also transitively: a shares
// with b, b with c, so all three are one quake even though a and c share
// nothing.
func TestQuakesJoinsThroughSharedIDs(t *testing.T) {
	evs := []ingest.Event{ev("a", "x"), ev("b", "x", "y"), ev("c", "y"), ev("d"), ev("e", "f")}
	group, n := Quakes(evs)
	if n != 3 {
		t.Fatalf("%d quakes, want 3", n)
	}
	if group["a"] != group["c"] || group["a"] != group["y"] {
		t.Errorf("a, c and y in different quakes: %v", group)
	}
	if group["a"] == group["d"] || group["d"] == group["e"] || group["e"] != group["f"] {
		t.Errorf("groups %v", group)
	}
}

func TestWithoutMergingCountsDistinctIDs(t *testing.T) {
	// "a" written twice (a revision) is one record keyed by id; "b" is the
	// same quake under another network id, so a duplicate.
	evs := []ingest.Event{ev("a"), ev("a", "b"), ev("b"), ev("c")}
	got := WithoutMerging(evs)
	if got != (Dups{Records: 3, Quakes: 2, Duplicates: 1}) {
		t.Fatalf("got %+v", got)
	}
	if r := got.Rate(); r < 0.333 || r > 0.334 {
		t.Errorf("rate %v", r)
	}
	if (Dups{}).Rate() != 0 {
		t.Error("empty rate not 0")
	}
}

func TestHeldCountsRecordsSharingAQuake(t *testing.T) {
	group, _ := Quakes([]ingest.Event{ev("a", "b"), ev("b"), ev("c")})
	// One store holding both network versions of the same quake, and one
	// record (z) whose id was never written: its own quake.
	got := Held([]ingest.Event{ev("a", "b"), ev("b"), ev("c"), ev("z")}, group)
	if got != (Dups{Records: 4, Quakes: 3, Duplicates: 1}) {
		t.Fatalf("got %+v", got)
	}
	// A record found only through an alias id.
	got = Held([]ingest.Event{ev("q", "c")}, group)
	if got != (Dups{Records: 1, Quakes: 1}) {
		t.Fatalf("alias lookup: %+v", got)
	}
}

// On the committed extract: USGS already folded every network's report into
// one feature, so the extract itself has no duplicates; with the derived
// single-network versions a store without id merging would hold 321
// duplicates (620 derived versions, 299 of them under the event's own id).
func TestDupsOnExtract(t *testing.T) {
	evs, _, err := Load("../../testdata/usgs_2024-01_m2.5_first1000.geojson")
	if err != nil {
		t.Fatal(err)
	}
	if got := WithoutMerging(evs); got != (Dups{Records: 1000, Quakes: 1000}) {
		t.Errorf("extract: %+v", got)
	}
	all, _ := WithDerived(evs)
	if got := WithoutMerging(all); got != (Dups{Records: 1321, Quakes: 1000, Duplicates: 321}) {
		t.Errorf("with derived: %+v", got)
	}
}
