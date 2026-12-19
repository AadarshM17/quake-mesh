package feed

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/AadarshM17/quake-mesh/internal/ring"
)

func feat(id string, at time.Time) string {
	return `{"type":"Feature","id":"` + id + `","properties":{"time":` +
		strconv.FormatInt(at.UnixMilli(), 10) + `,"updated":` + strconv.FormatInt(at.UnixMilli(), 10) + `,"ids":",` + id + `,"},` +
		`"geometry":{"type":"Point","coordinates":[10.5,20.5,5]}}`
}

var t0 = time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC)

func smallRecording(t *testing.T) *Recording {
	t.Helper()
	body := `{"type":"FeatureCollection","features":[` +
		feat("b", t0.Add(30*time.Minute)) + "," + feat("a", t0) + "," +
		`{"type":"Feature","id":"notime","properties":{}}` + "," + feat("c", t0.Add(2*time.Hour)) + `]}`
	rec, err := LoadRecording(strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	return rec
}

func TestRecordingWindow(t *testing.T) {
	rec := smallRecording(t)
	if rec.Len() != 3 {
		t.Fatalf("len %d, want 3 (the feature without a time is dropped)", rec.Len())
	}
	cases := []struct {
		at       time.Time
		lo, hi   int
		modified time.Time
	}{
		{t0.Add(-time.Minute), 0, 0, time.Time{}},
		{t0, 0, 1, t0},
		{t0.Add(time.Hour), 0, 2, t0.Add(30 * time.Minute)},
		{t0.Add(3 * time.Hour), 0, 3, t0.Add(2 * time.Hour)},
		{t0.Add(24*time.Hour + time.Minute), 1, 3, t0.Add(24 * time.Hour)},                   // a left
		{t0.Add(24*time.Hour + 45*time.Minute), 2, 3, t0.Add(24*time.Hour + 30*time.Minute)}, // b left
		{t0.Add(27 * time.Hour), 3, 3, t0.Add(26 * time.Hour)},                               // all left
	}
	for _, c := range cases {
		lo, hi, mod := rec.At(c.at)
		if lo != c.lo || hi != c.hi || !mod.Equal(c.modified) {
			t.Errorf("At(%s) = %d, %d, %s; want %d, %d, %s", c.at, lo, hi, mod, c.lo, c.hi, c.modified)
		}
	}
}

// The counter sees every request: a 200 with the window's features, a 304
// while the content is unchanged, and a 200 again after an event enters.
func TestFeedServerCounts(t *testing.T) {
	now := t0.Add(time.Hour)
	srv := &FeedServer{Rec: smallRecording(t), Clock: func() time.Time { return now }}
	hs := httptest.NewServer(srv)
	defer hs.Close()
	p := &Poller{URL: hs.URL}
	ctx := context.Background()

	res, err := p.Poll(ctx)
	if err != nil || res.Status != 200 || res.Total != 2 || res.LastModified != t0.Add(30*time.Minute).Format(http.TimeFormat) {
		t.Fatalf("first poll %+v, %v", res, err)
	}
	now = now.Add(time.Minute)
	if res, err = p.Poll(ctx); err != nil || res.Status != 304 {
		t.Fatalf("second poll %+v, %v", res, err)
	}
	now = t0.Add(2 * time.Hour)
	if res, err = p.Poll(ctx); err != nil || res.Status != 200 || res.Total != 3 {
		t.Fatalf("third poll %+v, %v", res, err)
	}
	resp, err := http.Post(hs.URL, "text/plain", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()

	st := srv.Stats()
	if st.Requests != 4 || st.ByStatus[200] != 2 || st.ByStatus[304] != 1 || st.ByStatus[405] != 1 || st.Features != 5 || st.Bytes <= 0 {
		t.Fatalf("stats %+v", st)
	}
	srv.Reset()
	if st := srv.Stats(); st.Requests != 0 || st.Features != 0 || len(st.ByStatus) != 0 {
		t.Fatalf("after reset %+v", st)
	}
}

func TestRecordingOfTheExtract(t *testing.T) {
	f, err := os.Open(fixture)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	rec, err := LoadRecording(f)
	if err != nil {
		t.Fatal(err)
	}
	first, last := rec.Span()
	if rec.Len() != 1000 || !first.Before(last) {
		t.Fatalf("len %d span %s..%s", rec.Len(), first, last)
	}
	// One day after the first event the window holds exactly the events of
	// the day before, all of them parsable.
	at := first.Add(24 * time.Hour)
	lo, hi, _ := rec.At(at)
	srv := &FeedServer{Rec: rec, Clock: func() time.Time { return at }}
	hs := httptest.NewServer(srv)
	defer hs.Close()
	res, err := (&Poller{URL: hs.URL}).Poll(context.Background())
	if err != nil || res.Total != hi-lo || len(res.Skips) != 0 || hi-lo == 0 {
		t.Fatalf("poll %+v (window %d..%d), %v", res, lo, hi, err)
	}
	if st := srv.Stats(); st.Requests != 1 || st.Features != hi-lo {
		t.Fatalf("stats %+v", st)
	}
}

func TestOwnsFeedPicksOneNode(t *testing.T) {
	rg := ring.New(128, "n1", "n2", "n3", "n4", "n5")
	owners := 0
	for _, n := range []string{"n1", "n2", "n3", "n4", "n5"} {
		if OwnsFeed(rg, AllDay, n) {
			owners++
		}
	}
	if owners != 1 {
		t.Fatalf("%d owners of the feed, want 1", owners)
	}
}
