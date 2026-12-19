package ingest

import (
	"reflect"
	"testing"
)

func TestParseBBox(t *testing.T) {
	b, err := ParseBBox("179, -30,-179,-20")
	if err != nil {
		t.Fatal(err)
	}
	if b != (BBox{MinLon: 179, MinLat: -30, MaxLon: -179, MaxLat: -20}) || !b.CrossesAntimeridian() {
		t.Fatalf("parsed %+v", b)
	}
	if b.String() != "179,-30,-179,-20" {
		t.Fatalf("String() = %q", b.String())
	}
	for _, bad := range []string{"", "1,2,3", "1,2,3,4,5", "a,0,1,1", "0,0,181,1", "-181,0,1,1",
		"0,-91,1,1", "0,0,1,91", "0,10,1,5", "NaN,0,1,1", "0,0,Inf,1"} {
		if _, err := ParseBBox(bad); err == nil {
			t.Errorf("ParseBBox(%q) accepted", bad)
		}
	}
}

func TestBBoxContains(t *testing.T) {
	noto := BBox{MinLon: 136, MinLat: 36, MaxLon: 138, MaxLat: 38}
	wrap := BBox{MinLon: 179, MinLat: -30, MaxLon: -179, MaxLat: -20}
	cases := []struct {
		b        BBox
		lat, lon float64
		want     bool
	}{
		{noto, 37.4874, 137.271, true},
		{noto, 36, 136, true}, // edges are inclusive
		{noto, 38, 138, true},
		{noto, 38.01, 137, false},
		{noto, 37, 135.99, false},
		{wrap, -23.1139, 179.9098, true},
		{wrap, -23.9087, -179.7585, true},
		{wrap, -25, 180, true},
		{wrap, -25, -180, true},
		{wrap, -25, 178.99, false},
		{wrap, -25, -178.99, false},
		{wrap, -25, 0, false}, // the far side of the globe is outside
		{wrap, -19.9, 179.5, false},
	}
	for _, c := range cases {
		if got := c.b.Contains(c.lat, c.lon); got != c.want {
			t.Errorf("%v contains (%v, %v) = %v, want %v", c.b, c.lat, c.lon, got, c.want)
		}
	}
}

func TestBBoxTiles(t *testing.T) {
	cases := []struct {
		b    BBox
		want []Tile
	}{
		// 36..38 N touches the 38 row on its southern edge.
		{BBox{136.5, 36.5, 137.5, 38}, []Tile{"36_136", "36_137", "37_136", "37_137", "38_136", "38_137"}},
		// Across the antimeridian: columns 179, -180 and -179, not the
		// 358 columns in between.
		{BBox{179, -21.5, -179, -20.5}, []Tile{"-22_179", "-22_-180", "-22_-179", "-21_179", "-21_-180", "-21_-179"}},
		// Longitude 180 belongs to column -180, latitude 90 to row 89.
		{BBox{179.5, 89.5, 180, 90}, []Tile{"89_179", "89_-180"}},
		// A point.
		{BBox{-155.2, 19.4, -155.2, 19.4}, []Tile{"19_-156"}},
	}
	for _, c := range cases {
		got := c.b.Tiles()
		if !reflect.DeepEqual(got, c.want) {
			t.Errorf("%v tiles = %v, want %v", c.b, got, c.want)
		}
		for _, tl := range got {
			if !c.b.TileSet()[tl] {
				t.Errorf("TileSet misses %s", tl)
			}
		}
	}
	if n := len((BBox{-180, -90, 180, 90}).Tiles()); n != 64800 {
		t.Fatalf("whole globe covers %d tiles, want 64800", n)
	}
	if n := len((BBox{170, 0, -170, 0.5}).Tiles()); n != 21 {
		t.Fatalf("170E..170W covers %d columns, want 21", n)
	}
}

// Every point the box contains lies in one of the box's tiles.
func TestBBoxTilesCoverContainedPoints(t *testing.T) {
	boxes := []BBox{{179, -30, -179, -20}, {170, -40, -170, -10}, {136, 36, 138, 38}, {-180, -90, 180, 90}, {-10.5, 50.25, 2, 60}}
	for _, b := range boxes {
		set := b.TileSet()
		for lat := -90.0; lat <= 90; lat += 0.25 {
			for lon := -180.0; lon <= 180; lon += 0.25 {
				if b.Contains(lat, lon) && !set[TileOf(lat, lon)] {
					t.Fatalf("%v contains (%v, %v) but not its tile %s", b, lat, lon, TileOf(lat, lon))
				}
			}
		}
	}
}
