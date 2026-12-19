package feed

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/AadarshM17/quake-mesh/internal/ring"
)

// The committed extract has the same FeatureCollection layout as the live
// summary feed, so it stands in for the feed body here.
const fixture = "../../testdata/usgs_2024-01_m2.5_first1000.geojson"

const lastMod = "Thu, 17 Dec 2026 10:00:00 GMT"

func readFixture(t *testing.T) []byte {
	t.Helper()
	b, err := os.ReadFile(fixture)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// feedServer answers every request with the next handler in steps (the
// last one repeats) and records the If-Modified-Since each request sent.
type feedServer struct {
	*httptest.Server
	mu    sync.Mutex
	steps []http.HandlerFunc
	ims   []string
}

func newFeedServer(t *testing.T, steps ...http.HandlerFunc) *feedServer {
	fs := &feedServer{steps: steps}
	fs.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fs.mu.Lock()
		i := min(len(fs.ims), len(fs.steps)-1)
		fs.ims = append(fs.ims, r.Header.Get("If-Modified-Since"))
		fs.mu.Unlock()
		fs.steps[i](w, r)
	}))
	t.Cleanup(fs.Close)
	return fs
}

func (fs *feedServer) sent() []string {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return append([]string(nil), fs.ims...)
}

func ok(body []byte, lm string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if lm != "" {
			w.Header().Set("Last-Modified", lm)
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write(body)
	}
}

// conditional behaves like a static file server: 304 when the request's
// If-Modified-Since matches the body's Last-Modified.
func conditional(body []byte, lm string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("If-Modified-Since") == lm {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		ok(body, lm)(w, r)
	}
}

func status(code int, header ...string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		for i := 0; i+1 < len(header); i += 2 {
			w.Header().Set(header[i], header[i+1])
		}
		w.WriteHeader(code)
	}
}

func TestPoll200Then304(t *testing.T) {
	srv := newFeedServer(t, conditional(readFixture(t), lastMod))
	p := &Poller{URL: srv.URL, Interval: 42 * time.Second}

	res, err := p.Poll(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != 200 || res.NotModified || res.Total != 1000 || len(res.Events) != 1000 || res.Dropped != 0 || len(res.Skips) != 0 {
		t.Fatalf("first poll: status=%d notModified=%v total=%d kept=%d dropped=%d skips=%d",
			res.Status, res.NotModified, res.Total, len(res.Events), res.Dropped, len(res.Skips))
	}
	if res.LastModified != lastMod || res.Wait != 42*time.Second || res.Failures != 0 {
		t.Fatalf("first poll: lastModified=%q wait=%v failures=%d", res.LastModified, res.Wait, res.Failures)
	}

	res, err = p.Poll(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != 304 || !res.NotModified || res.Total != 0 || len(res.Events) != 0 || res.Wait != 42*time.Second {
		t.Fatalf("second poll: %+v", res)
	}
	if got := srv.sent(); len(got) != 2 || got[0] != "" || got[1] != lastMod {
		t.Fatalf("If-Modified-Since sent = %q", got)
	}
}

// A 200 without Last-Modified leaves nothing to send, so the next request
// is unconditional.
func TestPollWithoutLastModified(t *testing.T) {
	srv := newFeedServer(t, ok(readFixture(t), ""))
	p := &Poller{URL: srv.URL}
	for i := 0; i < 2; i++ {
		if _, err := p.Poll(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if got := srv.sent(); got[0] != "" || got[1] != "" {
		t.Fatalf("If-Modified-Since sent = %q", got)
	}
}

func TestPoll429BacksOffAndHonoursRetryAfter(t *testing.T) {
	now := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	body := readFixture(t)
	srv := newFeedServer(t,
		ok(body, lastMod),
		status(http.StatusTooManyRequests), // no Retry-After: plain backoff
		status(http.StatusTooManyRequests, "Retry-After", "30"),
		status(http.StatusTooManyRequests, "Retry-After", now.Add(90*time.Second).Format(http.TimeFormat)),
		status(http.StatusTooManyRequests, "Retry-After", "3600"), // capped at MaxBackoff
		conditional(body, lastMod),
	)
	p := &Poller{URL: srv.URL, Interval: time.Minute, MinBackoff: 10 * time.Second, MaxBackoff: 2 * time.Minute,
		Now: func() time.Time { return now }}
	ctx := context.Background()
	if _, err := p.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	want := []struct {
		retryAfter, wait time.Duration
	}{
		{0, 10 * time.Second},                // failure 1: MinBackoff
		{30 * time.Second, 30 * time.Second}, // failure 2: backoff 20 s < Retry-After 30 s
		{90 * time.Second, 90 * time.Second}, // failure 3: backoff 40 s < HTTP-date 90 s ahead
		{time.Hour, 2 * time.Minute},         // failure 4: capped
	}
	for i, w := range want {
		res, err := p.Poll(ctx)
		if !errors.Is(err, ErrRateLimited) {
			t.Fatalf("429 #%d: err = %v", i+1, err)
		}
		if res.Status != 429 || res.Failures != i+1 || res.RetryAfter != w.retryAfter || res.Wait != w.wait {
			t.Fatalf("429 #%d: status=%d failures=%d retryAfter=%v wait=%v, want retryAfter=%v wait=%v",
				i+1, res.Status, res.Failures, res.RetryAfter, res.Wait, w.retryAfter, w.wait)
		}
		if len(res.Events) != 0 || res.LastModified != lastMod {
			t.Fatalf("429 #%d changed state: events=%d lastModified=%q", i+1, len(res.Events), res.LastModified)
		}
	}
	// Recovery: the 429s kept the old Last-Modified, so the feed answers 304
	// and the failure count resets.
	res, err := p.Poll(ctx)
	if err != nil || !res.NotModified || res.Failures != 0 || res.Wait != time.Minute {
		t.Fatalf("after 429s: err=%v %+v", err, res)
	}
	for i, ims := range srv.sent()[1:] {
		if ims != lastMod {
			t.Fatalf("request %d sent If-Modified-Since %q", i+2, ims)
		}
	}
}

func TestPollMalformedBodies(t *testing.T) {
	bodies := map[string]string{
		"empty":            "",
		"html error page":  "<html><body>Service Unavailable</body></html>",
		"truncated":        `{"type":"FeatureCollection","features":[{"type":"Feature","id":"x"`,
		"not a collection": `{"type":"Feature","id":"x","properties":{}}`,
		"features object":  `{"type":"FeatureCollection","features":{}}`,
	}
	for name, body := range bodies {
		t.Run(name, func(t *testing.T) {
			srv := newFeedServer(t, ok(readFixture(t), lastMod), ok([]byte(body), "Fri, 18 Dec 2026 10:00:00 GMT"))
			p := &Poller{URL: srv.URL, MinBackoff: time.Second, MaxBackoff: time.Minute}
			if _, err := p.Poll(context.Background()); err != nil {
				t.Fatal(err)
			}
			for i := 1; i <= 3; i++ {
				res, err := p.Poll(context.Background())
				if !errors.Is(err, ErrMalformed) {
					t.Fatalf("poll %d: err = %v", i, err)
				}
				if res.Status != 200 || len(res.Events) != 0 || res.Total != 0 {
					t.Fatalf("poll %d: %+v", i, res)
				}
				// The broken body's Last-Modified is not adopted, so the
				// next poll asks for the full feed again.
				if res.LastModified != lastMod {
					t.Fatalf("poll %d: lastModified = %q", i, res.LastModified)
				}
				if want := time.Duration(1<<(i-1)) * time.Second; res.Wait != want || res.Failures != i {
					t.Fatalf("poll %d: wait=%v failures=%d, want wait %v", i, res.Wait, res.Failures, want)
				}
			}
		})
	}
}

// A collection whose features are partly bad is not malformed: the good
// features are returned and the bad ones reported as skips.
func TestPollSkipsBadFeatures(t *testing.T) {
	body := `{"type":"FeatureCollection","features":[
{"type":"Feature","id":"hv1","properties":{"time":1,"updated":2,"ids":",hv1,"},"geometry":{"type":"Point","coordinates":[-155.3,19.4,1]}},
{"type":"Feature","id":"bad","properties":{"time":1},"geometry":{"type":"Point","coordinates":[0,0]}}]}`
	srv := newFeedServer(t, ok([]byte(body), lastMod))
	res, err := (&Poller{URL: srv.URL}).Poll(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if res.Total != 1 || len(res.Events) != 1 || len(res.Skips) != 1 || res.Skips[0].ID != "bad" || res.LastModified != lastMod {
		t.Fatalf("%+v", res)
	}
}

func TestPollServerErrorsDoubleAndCap(t *testing.T) {
	srv := newFeedServer(t, status(http.StatusInternalServerError))
	p := &Poller{URL: srv.URL, MinBackoff: time.Second, MaxBackoff: 5 * time.Second}
	want := []time.Duration{1, 2, 4, 5, 5}
	for i, w := range want {
		res, err := p.Poll(context.Background())
		if err == nil || errors.Is(err, ErrRateLimited) || errors.Is(err, ErrMalformed) {
			t.Fatalf("poll %d: err = %v", i+1, err)
		}
		if res.Status != 500 || res.Wait != w*time.Second {
			t.Fatalf("poll %d: status=%d wait=%v, want %v", i+1, res.Status, res.Wait, w*time.Second)
		}
	}
}

func TestPollUnreachable(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close()
	res, err := (&Poller{URL: url, MinBackoff: 3 * time.Second}).Poll(context.Background())
	if err == nil || res.Status != 0 || res.Wait != 3*time.Second || res.Failures != 1 {
		t.Fatalf("err=%v %+v", err, res)
	}
}

func TestPollSendsUserAgent(t *testing.T) {
	var ua string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ua = r.Header.Get("User-Agent")
		w.WriteHeader(http.StatusNotModified)
	}))
	defer srv.Close()
	if _, err := (&Poller{URL: srv.URL}).Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	if ua != DefaultUserAgent {
		t.Fatalf("User-Agent = %q", ua)
	}
}

// Five pollers, one per node, each keeping its primary tiles: every event in
// the feed is kept by exactly one node, the one the ring names.
func TestPrimaryOfSplitsTheFeed(t *testing.T) {
	srv := newFeedServer(t, ok(readFixture(t), lastMod))
	nodes := []string{"n1", "n2", "n3", "n4", "n5"}
	rg := ring.New(128, nodes...)
	keptBy := map[string]string{}
	for _, n := range nodes {
		res, err := (&Poller{URL: srv.URL, Keep: PrimaryOf(rg, n)}).Poll(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if res.Total != 1000 || len(res.Events)+res.Dropped != 1000 || len(res.Events) == 0 {
			t.Fatalf("%s: total=%d kept=%d dropped=%d", n, res.Total, len(res.Events), res.Dropped)
		}
		for _, ev := range res.Events {
			if prev, dup := keptBy[ev.ID]; dup {
				t.Fatalf("%s kept by %s and %s", ev.ID, prev, n)
			}
			if p := rg.Primary(string(ev.Tile)); p != n {
				t.Fatalf("%s kept by %s, primary is %s", ev.ID, n, p)
			}
			keptBy[ev.ID] = n
		}
	}
	if len(keptBy) != 1000 {
		t.Fatalf("kept %d distinct events, want 1000", len(keptBy))
	}
}

func TestRunStopsWithContext(t *testing.T) {
	srv := newFeedServer(t, ok(readFixture(t), lastMod), status(http.StatusNotModified))
	ctx, cancel := context.WithCancel(context.Background())
	var polls []int
	done := make(chan struct{})
	go func() {
		(&Poller{URL: srv.URL, Interval: time.Millisecond}).Run(ctx, func(res Result, err error) {
			if err != nil {
				t.Error(err)
			}
			polls = append(polls, res.Status)
			if len(polls) == 3 {
				cancel()
			}
		})
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop")
	}
	if len(polls) != 3 || polls[0] != 200 || polls[1] != 304 || polls[2] != 304 {
		t.Fatalf("statuses = %v", polls)
	}
}
