package quakemesh

// TestWorkedExample recomputes every number in docs/WORKED_EXAMPLE.md from
// the code and the committed extract, logs it (run with -v to see them), and
// fails if the page no longer states it.

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/replay"
	"github.com/AadarshM17/quake-mesh/internal/ring"
	"github.com/AadarshM17/quake-mesh/internal/store"
)

const workedExample = "docs/WORKED_EXAMPLE.md"

func TestWorkedExample(t *testing.T) {
	doc := readFile(t, workedExample)
	states := func(what, s string) {
		t.Helper()
		t.Logf("%s: %s", what, s)
		if !strings.Contains(doc, s) {
			t.Errorf("%s does not state %s %q", workedExample, what, s)
		}
	}

	f, err := os.Open("testdata/usgs_2024-01_m2.5_first1000.geojson")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	evs, _, err := ingest.ParseFeatureCollection(f)
	if err != nil {
		t.Fatal(err)
	}
	byID := map[string]ingest.Event{}
	for _, e := range evs {
		byID[e.ID] = e
	}
	noto, ok := byID["us6000m0xl"]
	if !ok {
		t.Fatal("us6000m0xl is not in the extract")
	}
	hawaii, ok := byID["hv73706337"]
	if !ok {
		t.Fatal("hv73706337 is not in the extract")
	}

	// The event.
	for _, id := range noto.IDs {
		states("id", "`"+id+"`")
	}
	if len(noto.IDs) != 3 {
		t.Errorf("us6000m0xl lists %d ids, the page says three", len(noto.IDs))
	}
	states("magnitude", fmt.Sprintf("%v (`%s`)", *noto.Mag, noto.MagType))
	states("coordinates", fmt.Sprintf("%v, %v", noto.Lat, noto.Lon))
	states("updated", strconv.FormatInt(noto.Updated, 10))

	// Step 1: tiles.
	states("tile", "**`"+string(noto.Tile)+"`**")
	states("tile", "**`"+string(hawaii.Tile)+"`**")
	states("Hawaii coordinates", fmt.Sprintf("%v, %v", hawaii.Lat, hawaii.Lon))
	if noto.Tile != ingest.TileOf(noto.Lat, noto.Lon) || hawaii.Tile != "19_-156" {
		t.Errorf("tiles %s and %s", noto.Tile, hawaii.Tile)
	}

	// Step 2: owners on the 5-node ring the in-process cluster builds.
	r := ring.New(128, "n1", "n2", "n3", "n4", "n5")
	for _, c := range []struct {
		tile   ingest.Tile
		owners string
		points []string // the points the page walks past, in order
	}{
		{noto.Tile, "n1, n5, n3", []string{"n1#91", "n5#90", "n3#19", "n3#18", "n2#84"}},
		{hawaii.Tile, "n5, n1, n3", []string{"n5#65", "n1#32", "n3#8"}},
	} {
		h := ring.Hash(string(c.tile))
		states("tile hash", fmt.Sprintf("`%016x`", h))
		got := strings.Join(r.Owners(string(c.tile), 3), ", ")
		if got != c.owners {
			t.Errorf("owners of %s are %s, the page says %s", c.tile, got, c.owners)
		}
		states("owners", c.owners)
		// The listed points are the ones that follow the tile's hash.
		prev := h
		for i, p := range c.points {
			ph := ring.Hash(p)
			if ph < prev || (i == 0 && ph < h) {
				t.Errorf("point %s (%016x) does not follow %016x", p, ph, prev)
			}
			if c.tile == noto.Tile {
				states("point hash", fmt.Sprintf("`%016x` | %s", ph, p))
			}
			prev = ph
		}
		if !nextPointsAre(c.points, h) {
			t.Errorf("points after %s are not %v", c.tile, c.points)
		}
	}
	if got := strings.Join(r.Owners(string(noto.Tile), 4), ", "); got != "n1, n5, n3, n2" {
		t.Errorf("4 owners of %s are %s, the page says n1, n5, n3, n2", noto.Tile, got)
	}
	states("N = 4 walk", "take n2 from n2#84")
	states("point before the tile", fmt.Sprintf("`%016x` | n5#104", ring.Hash("n5#104")))

	// Step 3: the derived versions and the merge, in both orders.
	derived := replay.Derive([]ingest.Event{noto})
	if len(derived) != 3 {
		t.Fatalf("%d derived versions", len(derived))
	}
	for _, d := range derived {
		states("derived updated", fmt.Sprintf("`%s` | `%s` | %d (−%d)", d.ID, d.ID, d.Updated, noto.Updated-d.Updated))
	}
	all, _ := replay.WithDerived([]ingest.Event{noto})
	var order, counts []string
	s := store.New()
	for _, e := range all {
		s.Put(store.Record{Event: e, Origin: "n1"})
		order = append(order, e.ID)
		counts = append(counts, strconv.Itoa(s.Stats().Events))
	}
	if got := strings.Join(order, " "); got != "us6000m0xl pt24001001 at00s6kml3 us6000m0xl" {
		t.Errorf("replay order %s", got)
	}
	if got := strings.Join(counts, " "); got != "1 2 3 1" {
		t.Errorf("records after each put %s, the page says 1 2 3 1", got)
	}
	got, ok := s.Get("pt24001001")
	if !ok || got.Event.ID != "us6000m0xl" || got.Event.Updated != noto.Updated {
		t.Errorf("GET pt24001001 after D = %+v", got.Event)
	}
	rev := store.New()
	for i := len(all) - 1; i >= 0; i-- {
		changed := rev.Put(store.Record{Event: all[i], Origin: "n1"})
		if i < len(all)-1 && changed {
			t.Errorf("an older version %s changed the store", all[i].ID)
		}
	}
	if fmt.Sprint(rev.All()) != fmt.Sprint(s.All()) {
		t.Error("newest-first order ends in a different state")
	}
	a := store.Record{Event: noto, Origin: "n1"}
	b := store.Record{Event: noto, Origin: "n5"}
	if !store.Newer(b, a) || store.Newer(a, b) {
		t.Error("the copy from n5 should win the tie")
	}
	states("tie", "the copy from **n5** wins")

	// Step 4: quorum overlap over every acknowledging set and reading set.
	owners := []string{"n1", "n5", "n3"}
	for _, c := range []struct {
		r          int
		want, text string
	}{{2, "9 of 9", "**9 of 9** cells name at least one node"}, {1, "3 of 9", "**3 of 9** miss the write"}} {
		total, hit := 0, 0
		for _, w := range subsets(owners, 2) {
			for _, rd := range subsets(owners, c.r) {
				total++
				if overlaps(w, rd) {
					hit++
				}
			}
		}
		n := hit
		if c.r == 1 {
			n = total - hit
		}
		if got := fmt.Sprintf("%d of %d", n, total); got != c.want {
			t.Errorf("R=%d: %s, the page says %s", c.r, got, c.want)
		}
		states("quorum", c.text)
	}
}

// nextPointsAre reports whether points are, in order, the ring points with
// the smallest hashes at or after h on a 5-node ring of 128 points each.
func nextPointsAre(points []string, h uint64) bool {
	var after []uint64
	for _, n := range []string{"n1", "n2", "n3", "n4", "n5"} {
		for i := 0; i < 128; i++ {
			if p := ring.Hash(n + "#" + strconv.Itoa(i)); p >= h {
				after = append(after, p)
			}
		}
	}
	for _, p := range points {
		ph := ring.Hash(p)
		for _, q := range after {
			if q < ph {
				return false // some point lies between h and p
			}
		}
		rest := after[:0]
		for _, q := range after {
			if q != ph {
				rest = append(rest, q)
			}
		}
		after = rest
	}
	return true
}

func subsets(s []string, k int) [][]string {
	if k == 0 {
		return [][]string{nil}
	}
	if len(s) < k {
		return nil
	}
	var out [][]string
	for _, rest := range subsets(s[1:], k-1) {
		out = append(out, append([]string{s[0]}, rest...))
	}
	return append(out, subsets(s[1:], k)...)
}

func overlaps(a, b []string) bool {
	for _, x := range a {
		for _, y := range b {
			if x == y {
				return true
			}
		}
	}
	return false
}

// TestReadmeLinksWorkedExample keeps the page reachable from the README.
func TestReadmeLinksWorkedExample(t *testing.T) {
	if !strings.Contains(readFile(t, "README.md"), "]("+workedExample+")") {
		t.Errorf("README.md does not link %s", workedExample)
	}
}
