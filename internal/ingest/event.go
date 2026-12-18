// Package ingest turns USGS GeoJSON into normalised Event values and maps each
// event to the 1-degree tile that decides where it is stored.
package ingest

import (
	"fmt"
	"math"
)

// Event is one earthquake (or other seismic event) as quake-mesh stores it.
// Times are Unix milliseconds, as in the USGS feed.
type Event struct {
	ID      string   `json:"id"`      // preferred USGS id, e.g. "us7000lvjc"
	IDs     []string `json:"ids"`     // every network id USGS lists for the event, sorted
	Time    int64    `json:"time"`    // origin time
	Updated int64    `json:"updated"` // last revision time; the LWW clock
	Mag     *float64 `json:"mag"`     // nil when USGS has no magnitude yet
	MagType string   `json:"magType,omitempty"`
	Place   string   `json:"place,omitempty"`
	Status  string   `json:"status,omitempty"` // "automatic" or "reviewed"
	Type    string   `json:"type,omitempty"`   // "earthquake", "explosion", ...
	Net     string   `json:"net,omitempty"`
	Lon     float64  `json:"lon"`
	Lat     float64  `json:"lat"`
	DepthKm float64  `json:"depthKm"`
	Tile    Tile     `json:"tile"`
}

// Tile names a 1-degree cell by the floor of its latitude and longitude, e.g.
// "19_-156" for the cell 19..20 N, 156..155 W.
type Tile string

// TileOf returns the 1-degree tile that contains the point. Latitude 90 falls
// in the top row and longitude 180 wraps to -180.
func TileOf(lat, lon float64) Tile {
	la := int(math.Floor(lat))
	if la > 89 {
		la = 89
	}
	if la < -90 {
		la = -90
	}
	lo := int(math.Floor(lon))
	if lo >= 180 {
		lo -= 360
	}
	if lo < -180 {
		lo += 360
	}
	return Tile(fmt.Sprintf("%d_%d", la, lo))
}

// AllTiles returns the 180*360 tiles that cover the globe.
func AllTiles() []Tile {
	out := make([]Tile, 0, 180*360)
	for la := -90; la < 90; la++ {
		for lo := -180; lo < 180; lo++ {
			out = append(out, Tile(fmt.Sprintf("%d_%d", la, lo)))
		}
	}
	return out
}
