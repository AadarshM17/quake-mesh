package ingest

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"strings"
)

type rawFeature struct {
	Type       string `json:"type"`
	ID         string `json:"id"`
	Properties struct {
		Mag     *float64 `json:"mag"`
		Place   string   `json:"place"`
		Time    *int64   `json:"time"`
		Updated *int64   `json:"updated"`
		Status  string   `json:"status"`
		Net     string   `json:"net"`
		IDs     string   `json:"ids"`
		MagType string   `json:"magType"`
		Type    string   `json:"type"`
	} `json:"properties"`
	Geometry *struct {
		Type        string    `json:"type"`
		Coordinates []float64 `json:"coordinates"`
	} `json:"geometry"`
}

type rawCollection struct {
	Type     string            `json:"type"`
	Features []json.RawMessage `json:"features"`
}

// Skip records a feature that was dropped and why.
type Skip struct {
	Index  int    `json:"index"`
	ID     string `json:"id,omitempty"`
	Reason string `json:"reason"`
}

// ParseFeatureCollection reads a USGS GeoJSON FeatureCollection. Features that
// cannot be used are reported in skips instead of failing the whole read; an
// error is returned only when the document itself is not a FeatureCollection.
func ParseFeatureCollection(r io.Reader) (events []Event, skips []Skip, err error) {
	var fc rawCollection
	if err := json.NewDecoder(r).Decode(&fc); err != nil {
		return nil, nil, fmt.Errorf("decode feature collection: %w", err)
	}
	if fc.Type != "FeatureCollection" {
		return nil, nil, fmt.Errorf("decode feature collection: type is %q", fc.Type)
	}
	for i, raw := range fc.Features {
		ev, err := ParseFeature(raw)
		if err != nil {
			skips = append(skips, Skip{Index: i, ID: ev.ID, Reason: err.Error()})
			continue
		}
		events = append(events, ev)
	}
	return events, skips, nil
}

// ParseFeature normalises one GeoJSON feature. On error the returned Event
// carries the id when one could be read, for reporting.
func ParseFeature(raw []byte) (Event, error) {
	var f rawFeature
	if err := json.Unmarshal(raw, &f); err != nil {
		return Event{}, fmt.Errorf("bad feature json: %w", err)
	}
	ev := Event{ID: strings.TrimSpace(f.ID)}
	if ev.ID == "" {
		return ev, errors.New("missing id")
	}
	p := f.Properties
	if p.Time == nil {
		return ev, errors.New("missing time")
	}
	if p.Updated == nil {
		return ev, errors.New("missing updated")
	}
	if f.Geometry == nil || len(f.Geometry.Coordinates) < 2 {
		return ev, errors.New("missing coordinates")
	}
	c := f.Geometry.Coordinates
	lon, lat := c[0], c[1]
	if !finite(lon) || !finite(lat) || lat < -90 || lat > 90 || lon < -180 || lon > 180 {
		return ev, fmt.Errorf("coordinates out of range: lon=%v lat=%v", lon, lat)
	}
	if p.Mag != nil && !finite(*p.Mag) {
		return ev, errors.New("magnitude is not finite")
	}
	ev.Time = *p.Time
	ev.Updated = *p.Updated
	ev.Mag = p.Mag
	ev.MagType = p.MagType
	ev.Place = p.Place
	ev.Status = p.Status
	ev.Type = p.Type
	ev.Net = p.Net
	ev.Lon, ev.Lat = lon, lat
	if len(c) >= 3 && finite(c[2]) {
		ev.DepthKm = c[2]
	}
	ev.IDs = NormaliseIDs(p.IDs, ev.ID)
	ev.Tile = TileOf(lat, lon)
	return ev, nil
}

// NormaliseIDs splits the USGS ids field (",us7000lvjc,hv74081826,") into a
// sorted, de-duplicated list that always contains primary.
func NormaliseIDs(field, primary string) []string {
	seen := map[string]bool{}
	var out []string
	add := func(id string) {
		id = strings.TrimSpace(id)
		if id != "" && !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	add(primary)
	for _, id := range strings.Split(field, ",") {
		add(id)
	}
	sort.Strings(out)
	return out
}

func finite(f float64) bool { return !math.IsNaN(f) && !math.IsInf(f, 0) }
