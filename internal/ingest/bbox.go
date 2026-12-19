package ingest

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
)

// BBox is a longitude/latitude rectangle in the GeoJSON order
// minLon,minLat,maxLon,maxLat. Edges are inclusive. A box whose MinLon is
// greater than its MaxLon crosses the antimeridian: 170,-40,-170,-10 runs
// from 170 E east across 180 to 170 W.
type BBox struct {
	MinLon, MinLat, MaxLon, MaxLat float64
}

// ParseBBox reads "minLon,minLat,maxLon,maxLat".
func ParseBBox(s string) (BBox, error) {
	parts := strings.Split(s, ",")
	if len(parts) != 4 {
		return BBox{}, errors.New("bbox must be minLon,minLat,maxLon,maxLat")
	}
	var v [4]float64
	for i, p := range parts {
		f, err := strconv.ParseFloat(strings.TrimSpace(p), 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return BBox{}, fmt.Errorf("bbox value %q is not a number", p)
		}
		v[i] = f
	}
	b := BBox{MinLon: v[0], MinLat: v[1], MaxLon: v[2], MaxLat: v[3]}
	if b.MinLon < -180 || b.MinLon > 180 || b.MaxLon < -180 || b.MaxLon > 180 {
		return BBox{}, errors.New("bbox longitudes must be within -180..180")
	}
	if b.MinLat < -90 || b.MaxLat > 90 || b.MinLat > b.MaxLat {
		return BBox{}, errors.New("bbox latitudes must be within -90..90 with minLat <= maxLat")
	}
	return b, nil
}

// String formats the box as ParseBBox reads it.
func (b BBox) String() string {
	f := func(x float64) string { return strconv.FormatFloat(x, 'f', -1, 64) }
	return f(b.MinLon) + "," + f(b.MinLat) + "," + f(b.MaxLon) + "," + f(b.MaxLat)
}

// CrossesAntimeridian reports whether the box wraps across longitude 180.
func (b BBox) CrossesAntimeridian() bool { return b.MinLon > b.MaxLon }

// Contains reports whether the point lies in the box, edges included.
func (b BBox) Contains(lat, lon float64) bool {
	if lat < b.MinLat || lat > b.MaxLat {
		return false
	}
	if b.CrossesAntimeridian() {
		return lon >= b.MinLon || lon <= b.MaxLon
	}
	return lon >= b.MinLon && lon <= b.MaxLon
}

// Tiles returns every 1-degree tile that holds a point of the box, rows
// south to north and, within a row, columns in the order the box covers
// them (west to east, across 180 for a wrapping box). A point on a tile's
// southern or western edge belongs to that tile, as in TileOf.
func (b BBox) Tiles() []Tile {
	rows := b.rows()
	cols := b.cols()
	out := make([]Tile, 0, len(rows)*len(cols))
	for _, la := range rows {
		for _, lo := range cols {
			out = append(out, Tile(fmt.Sprintf("%d_%d", la, lo)))
		}
	}
	return out
}

func (b BBox) rows() []int {
	lo, hi := floorLat(b.MinLat), floorLat(b.MaxLat)
	out := make([]int, 0, hi-lo+1)
	for la := lo; la <= hi; la++ {
		out = append(out, la)
	}
	return out
}

// cols returns the tile columns the box covers, west to east, each once.
// A wrapping box covers MinLon..180 and then -180..MaxLon. Longitude 180
// is column -180, as in TileOf.
func (b BBox) cols() []int {
	spans := [][2]float64{{b.MinLon, b.MaxLon}}
	if b.CrossesAntimeridian() {
		spans = [][2]float64{{b.MinLon, 180}, {-180, b.MaxLon}}
	}
	var out []int
	seen := map[int]bool{}
	for _, sp := range spans {
		for c := int(math.Floor(sp[0])); c <= int(math.Floor(sp[1])); c++ {
			col := c
			if col >= 180 {
				col -= 360
			}
			if !seen[col] {
				seen[col] = true
				out = append(out, col)
			}
		}
	}
	return out
}

func floorLat(lat float64) int {
	la := int(math.Floor(lat))
	if la > 89 {
		la = 89
	}
	return la
}

// TileSet returns the box's tiles as a set, for membership tests.
func (b BBox) TileSet() map[Tile]bool {
	ts := b.Tiles()
	out := make(map[Tile]bool, len(ts))
	for _, t := range ts {
		out[t] = true
	}
	return out
}
