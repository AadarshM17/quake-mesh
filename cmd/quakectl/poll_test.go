package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
)

// A stand-in feed serving the committed extract (same GeoJSON layout as the
// live feed) with a fixed Last-Modified, answering 304 to a matching
// If-Modified-Since.
func fixtureFeed(t *testing.T, before func(w http.ResponseWriter, n int64) bool) *httptest.Server {
	body, err := os.ReadFile(fixturePath)
	if err != nil {
		t.Fatal(err)
	}
	const lm = "Thu, 17 Dec 2026 10:00:00 GMT"
	var reqs atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if before != nil && before(w, reqs.Add(1)) {
			return
		}
		if r.Header.Get("If-Modified-Since") == lm {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("Last-Modified", lm)
		w.Write(body)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestPollKeepsEachEventOnce(t *testing.T) {
	srv := fixtureFeed(t, nil)
	var out bytes.Buffer
	rep, err := pollCmd([]string{"-url", srv.URL, "-polls", "2", "-every", "1ms"}, &out)
	if err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	if rep.Requests != 10 || rep.ByStatus[200] != 5 || rep.ByStatus[304] != 5 {
		t.Fatalf("requests=%d by status %v", rep.Requests, rep.ByStatus)
	}
	sum := 0
	for _, c := range rep.KeptBy {
		sum += c
	}
	if rep.Distinct != 1000 || rep.Duplicates != 0 || sum != 1000 || rep.Verified != 1000 || rep.Failed != 0 {
		t.Fatalf("report %+v", rep)
	}
	for _, ln := range rep.Lines {
		if ln.Poll == 2 && (ln.Status != 304 || ln.Kept != 0) {
			t.Fatalf("second poll %+v", ln)
		}
	}
	if !strings.Contains(out.String(), "verify:  1000/1000") {
		t.Fatalf("output:\n%s", out.String())
	}
}

// The first five requests get 429; every node backs off and its next poll
// fetches the feed.
func TestPollBacksOffAfter429(t *testing.T) {
	srv := fixtureFeed(t, func(w http.ResponseWriter, n int64) bool {
		if n <= 5 {
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusTooManyRequests)
			return true
		}
		return false
	})
	var out bytes.Buffer
	rep, err := pollCmd([]string{"-url", srv.URL, "-polls", "2", "-every", "1ms", "-min-backoff", "5ms"}, &out)
	if err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	if rep.ByStatus[429] != 5 || rep.ByStatus[200] != 5 || rep.Distinct != 1000 || rep.Verified != 1000 {
		t.Fatalf("by status %v, report %+v\n%s", rep.ByStatus, rep, out.String())
	}
	for _, ln := range rep.Lines {
		if ln.Poll == 1 && (ln.Status != 429 || ln.Wait.Milliseconds() != 5 || !strings.Contains(ln.Err, "rate limited")) {
			t.Fatalf("first poll %+v", ln)
		}
	}
}
