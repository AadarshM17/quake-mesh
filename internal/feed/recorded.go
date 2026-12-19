package feed

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"sync"
	"time"
)

// Recording is a past-day summary feed rebuilt from a historical USGS
// GeoJSON extract: at time t it holds the features whose origin time lies in
// (t-Window, t], as all_day.geojson would have at t. Its content changes only
// when an event enters or leaves the window.
type Recording struct {
	Window   time.Duration
	features []json.RawMessage // sorted by origin time
	times    []time.Time       // origin time of features[i]
}

// LoadRecording reads a GeoJSON FeatureCollection and keeps every feature
// that has an origin time, sorted by it. Window is set to 24 hours.
func LoadRecording(r io.Reader) (*Recording, error) {
	var fc struct {
		Type     string            `json:"type"`
		Features []json.RawMessage `json:"features"`
	}
	if err := json.NewDecoder(r).Decode(&fc); err != nil {
		return nil, fmt.Errorf("recording: %w", err)
	}
	if fc.Type != "FeatureCollection" {
		return nil, fmt.Errorf("recording: type is %q", fc.Type)
	}
	type item struct {
		raw json.RawMessage
		at  time.Time
	}
	items := make([]item, 0, len(fc.Features))
	for _, raw := range fc.Features {
		var f struct {
			Properties struct {
				Time *int64 `json:"time"`
			} `json:"properties"`
		}
		if json.Unmarshal(raw, &f) != nil || f.Properties.Time == nil {
			continue
		}
		items = append(items, item{raw, time.UnixMilli(*f.Properties.Time).UTC()})
	}
	sort.SliceStable(items, func(i, j int) bool { return items[i].at.Before(items[j].at) })
	rec := &Recording{Window: 24 * time.Hour}
	for _, it := range items {
		rec.features = append(rec.features, it.raw)
		rec.times = append(rec.times, it.at)
	}
	return rec, nil
}

// Len is the number of features in the recording.
func (rec *Recording) Len() int { return len(rec.features) }

// Span returns the origin times of the first and last feature.
func (rec *Recording) Span() (first, last time.Time) {
	if len(rec.times) == 0 {
		return time.Time{}, time.Time{}
	}
	return rec.times[0], rec.times[len(rec.times)-1]
}

// At returns the index range [lo, hi) of the features in the window at t and
// the time that content last changed (the latest entry or exit at or before
// t), truncated to the second as an HTTP date is.
func (rec *Recording) At(t time.Time) (lo, hi int, modified time.Time) {
	hi = sort.Search(len(rec.times), func(i int) bool { return rec.times[i].After(t) })
	from := t.Add(-rec.Window)
	lo = sort.Search(len(rec.times), func(i int) bool { return rec.times[i].After(from) })
	if hi > 0 {
		modified = rec.times[hi-1]
	}
	if lo > 0 {
		if left := rec.times[lo-1].Add(rec.Window); left.After(modified) {
			modified = left
		}
	}
	return lo, hi, modified.Truncate(time.Second)
}

// FeedStats counts what a FeedServer sent.
type FeedStats struct {
	Requests int         // GETs received
	ByStatus map[int]int // replies by status
	Features int         // features sent in 200 bodies
	Bytes    int64       // body bytes sent in 200 replies
}

// FeedServer serves a Recording as a summary feed at the time Clock returns,
// with Last-Modified and 304 replies to a current If-Modified-Since, and
// counts every request. It is safe for concurrent use.
type FeedServer struct {
	Rec   *Recording
	Clock func() time.Time

	mu    sync.Mutex
	stats FeedStats
}

// Stats returns a copy of the counters.
func (s *FeedServer) Stats() FeedStats {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.stats
	st.ByStatus = make(map[int]int, len(s.stats.ByStatus))
	for k, v := range s.stats.ByStatus {
		st.ByStatus[k] = v
	}
	return st
}

// Reset zeroes the counters.
func (s *FeedServer) Reset() {
	s.mu.Lock()
	s.stats = FeedStats{}
	s.mu.Unlock()
}

func (s *FeedServer) count(status, features int, n int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stats.ByStatus == nil {
		s.stats.ByStatus = map[int]int{}
	}
	s.stats.Requests++
	s.stats.ByStatus[status]++
	s.stats.Features += features
	s.stats.Bytes += n
}

func (s *FeedServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.count(http.StatusMethodNotAllowed, 0, 0)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	now := s.Clock()
	lo, hi, modified := s.Rec.At(now)
	if ims, err := http.ParseTime(r.Header.Get("If-Modified-Since")); err == nil && !modified.After(ims) {
		s.count(http.StatusNotModified, 0, 0)
		w.WriteHeader(http.StatusNotModified)
		return
	}
	var b bytes.Buffer
	fmt.Fprintf(&b, `{"type":"FeatureCollection","metadata":{"generated":%d,"title":"recorded past-day feed","count":%d},"features":[`,
		now.UnixMilli(), hi-lo)
	for i := lo; i < hi; i++ {
		if i > lo {
			b.WriteByte(',')
		}
		b.Write(s.Rec.features[i])
	}
	b.WriteString("]}")
	s.count(http.StatusOK, hi-lo, int64(b.Len()))
	w.Header().Set("Content-Type", "application/geo+json")
	w.Header().Set("Last-Modified", modified.UTC().Format(http.TimeFormat))
	w.Write(b.Bytes())
}
