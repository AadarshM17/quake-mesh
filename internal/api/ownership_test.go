package api

import (
	"context"
	"net/http/httptest"
	"testing"

	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/replicate"
	"github.com/AadarshM17/quake-mesh/internal/ring"
	"github.com/AadarshM17/quake-mesh/internal/store"
)

// TestStatusOwnershipFollowsRingVersion checks the cached tile counts
// against a direct count, and that a membership change on the ring is
// picked up on the next status call.
func TestStatusOwnershipFollowsRingVersion(t *testing.T) {
	rg := ring.New(64, "n1", "n2", "n3", "n4")
	coord := &replicate.Coordinator{Self: "n1", Ring: rg, Local: store.New(), Config: replicate.DefaultConfig}
	srv := httptest.NewServer((&Server{Coord: coord}).Handler())
	defer srv.Close()
	c := NewClient(nil, nil)
	ctx := context.Background()

	check := func(wantVersion uint64, members ...string) {
		t.Helper()
		st, err := c.Status(ctx, srv.URL)
		if err != nil {
			t.Fatal(err)
		}
		if st.RingVersion != wantVersion || len(st.Ownership) != len(members) || len(st.Members) != len(members) {
			t.Fatalf("version %d members %v ownership %v, want version %d and %v", st.RingVersion, st.Members, st.Ownership, wantVersion, members)
		}
		want := map[string]TileShare{}
		for _, tile := range ingest.AllTiles() {
			for i, o := range rg.Owners(string(tile), 3) {
				s := want[o]
				if i == 0 {
					s.Primary++
				}
				s.Owned++
				want[o] = s
			}
		}
		primary, owned := 0, 0
		for _, m := range members {
			if st.Ownership[m] != want[m] {
				t.Fatalf("%s: status %+v, direct count %+v", m, st.Ownership[m], want[m])
			}
			primary += st.Ownership[m].Primary
			owned += st.Ownership[m].Owned
		}
		if primary != 64800 || owned != 3*64800 {
			t.Fatalf("primary %d owned %d, want 64800 and %d", primary, owned, 3*64800)
		}
		if st.PrimaryTiles != st.Ownership["n1"].Primary {
			t.Fatalf("primaryTiles %d, ownership says %d", st.PrimaryTiles, st.Ownership["n1"].Primary)
		}
	}
	check(1, "n1", "n2", "n3", "n4")
	check(1, "n1", "n2", "n3", "n4") // served from the cache
	rg.Add("n5")
	check(2, "n1", "n2", "n3", "n4", "n5")
	rg.Remove("n3")
	check(3, "n1", "n2", "n4", "n5")
}
