package ingest

import (
	"os"
	"reflect"
	"strings"
	"testing"
)

const fixture = "../../testdata/usgs_2024-01_m2.5_first1000.geojson"

func TestTileOf(t *testing.T) {
	cases := []struct {
		lat, lon float64
		want     Tile
	}{
		{19.36, -155.297, "19_-156"}, // Volcano, Hawaii: floor(-155.3) = -156
		{37.5, 137.2, "37_137"},      // Noto peninsula
		{0, 0, "0_0"},
		{-0.1, -0.1, "-1_-1"},
		{90, 10, "89_10"},    // north pole joins the top row
		{-90, 10, "-90_10"},  // south pole is the bottom row
		{10, 180, "10_-180"}, // antimeridian wraps
		{10, -180, "10_-180"},
	}
	for _, c := range cases {
		if got := TileOf(c.lat, c.lon); got != c.want {
			t.Errorf("TileOf(%v, %v) = %q, want %q", c.lat, c.lon, got, c.want)
		}
	}
}

func TestAllTiles(t *testing.T) {
	tiles := AllTiles()
	if len(tiles) != 64800 {
		t.Fatalf("len = %d, want 64800", len(tiles))
	}
	seen := map[Tile]bool{}
	for _, tl := range tiles {
		if seen[tl] {
			t.Fatalf("duplicate tile %q", tl)
		}
		seen[tl] = true
	}
	if !seen["-90_-180"] || !seen["89_179"] {
		t.Fatal("corner tiles missing")
	}
}

func TestNormaliseIDs(t *testing.T) {
	got := NormaliseIDs(",us7000lvjc,hv74081826,", "hv74081826")
	want := []string{"hv74081826", "us7000lvjc"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	// primary missing from the field is still included; blanks and repeats dropped
	got = NormaliseIDs(",,b, a ,b,", "c")
	want = []string{"a", "b", "c"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

// A feature copied from the full January 2024 response
// (event hv74081826, merged from the hv and us networks).
const hawaii = `{"type":"Feature","properties":{"mag":2.6,"place":"11 km SW of Volcano, Hawaii",
"time":1706745147000,"updated":1713036661040,"status":"reviewed","net":"hv","code":"74081826",
"ids":",us7000lvjc,hv74081826,","sources":",us,hv,","magType":"ml","type":"earthquake"},
"geometry":{"type":"Point","coordinates":[-155.297,19.3608333333333,1.72]},"id":"hv74081826"}`

func TestParseFeature(t *testing.T) {
	ev, err := ParseFeature([]byte(hawaii))
	if err != nil {
		t.Fatal(err)
	}
	if ev.ID != "hv74081826" || ev.Time != 1706745147000 || ev.Updated != 1713036661040 {
		t.Fatalf("bad identity/time fields: %+v", ev)
	}
	if ev.Mag == nil || *ev.Mag != 2.6 || ev.MagType != "ml" {
		t.Fatalf("bad magnitude: %+v", ev)
	}
	if ev.Tile != "19_-156" || ev.DepthKm != 1.72 {
		t.Fatalf("bad location: tile=%q depth=%v", ev.Tile, ev.DepthKm)
	}
	if !reflect.DeepEqual(ev.IDs, []string{"hv74081826", "us7000lvjc"}) {
		t.Fatalf("ids = %v", ev.IDs)
	}
}

func TestParseFeatureRejects(t *testing.T) {
	cases := map[string]string{
		"missing id":          `{"properties":{"time":1,"updated":1},"geometry":{"coordinates":[1,2]}}`,
		"missing time":        `{"id":"x","properties":{"updated":1},"geometry":{"coordinates":[1,2]}}`,
		"missing updated":     `{"id":"x","properties":{"time":1},"geometry":{"coordinates":[1,2]}}`,
		"missing coordinates": `{"id":"x","properties":{"time":1,"updated":1},"geometry":{"coordinates":[1]}}`,
		"out of range":        `{"id":"x","properties":{"time":1,"updated":1},"geometry":{"coordinates":[200,2]}}`,
		"bad feature json":    `{"id":`,
	}
	for want, in := range cases {
		_, err := ParseFeature([]byte(in))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err = %v", want, err)
		}
	}
}

func TestParseFeatureNullMagnitude(t *testing.T) {
	ev, err := ParseFeature([]byte(`{"id":"x","properties":{"mag":null,"time":1,"updated":2},"geometry":{"coordinates":[1,2,3]}}`))
	if err != nil {
		t.Fatal(err)
	}
	if ev.Mag != nil {
		t.Fatalf("mag = %v, want nil", *ev.Mag)
	}
}

func TestParseFeatureCollectionSkipsBadFeatures(t *testing.T) {
	doc := `{"type":"FeatureCollection","features":[` + hawaii + `,{"id":"bad","properties":{}}]}`
	evs, skips, err := ParseFeatureCollection(strings.NewReader(doc))
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 1 || len(skips) != 1 || skips[0].ID != "bad" || skips[0].Index != 1 {
		t.Fatalf("events=%d skips=%+v", len(evs), skips)
	}
	if _, _, err := ParseFeatureCollection(strings.NewReader(`{"type":"Feature"}`)); err == nil {
		t.Fatal("expected error for non-collection")
	}
}

// The committed extract: counts were checked independently with a short
// Python script over the same file (see docs/DATA.md).
func TestParseFixture(t *testing.T) {
	f, err := os.Open(fixture)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	evs, skips, err := ParseFeatureCollection(f)
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 1000 || len(skips) != 0 {
		t.Fatalf("events=%d skips=%d", len(evs), len(skips))
	}
	multi := 0
	tiles := map[Tile]bool{}
	for _, ev := range evs {
		if len(ev.IDs) > 1 {
			multi++
		}
		tiles[ev.Tile] = true
	}
	if multi != 299 {
		t.Errorf("events with merged ids = %d, want 299", multi)
	}
	if len(tiles) != 515 {
		t.Errorf("distinct tiles = %d, want 515", len(tiles))
	}
	if evs[0].ID != "pr71435948" {
		t.Errorf("first event = %s", evs[0].ID)
	}
}

func FuzzParseFeature(f *testing.F) {
	f.Add([]byte(hawaii))
	f.Add([]byte(`{"id":"x","properties":{"time":1,"updated":1},"geometry":{"coordinates":[1e309,2]}}`))
	f.Add([]byte(`{}`))
	f.Fuzz(func(t *testing.T, b []byte) {
		ev, err := ParseFeature(b)
		if err != nil {
			return
		}
		if ev.ID == "" || ev.Tile == "" || len(ev.IDs) == 0 {
			t.Fatalf("accepted incomplete event %+v", ev)
		}
		if ev.Lat < -90 || ev.Lat > 90 || ev.Lon < -180 || ev.Lon > 180 {
			t.Fatalf("accepted out-of-range coordinates %+v", ev)
		}
	})
}
