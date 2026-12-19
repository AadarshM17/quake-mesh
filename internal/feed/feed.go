// Package feed polls the USGS real-time GeoJSON summary feed. A Poller sends
// If-Modified-Since with the Last-Modified time of the last body it parsed,
// so an unchanged feed costs a 304 and no body. Errors, 5xx replies, 429 and
// bodies that are not a GeoJSON FeatureCollection back off exponentially
// (429 also honours Retry-After). A Keep filter lets each node keep only the
// events in the tiles it is primary for.
package feed

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/ring"
)

// AllDay is the USGS summary feed of every event in the past day.
const AllDay = "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_day.geojson"

// Defaults for a Poller's zero fields. USGS regenerates the summary feeds
// about once a minute.
const (
	DefaultInterval   = time.Minute
	DefaultMinBackoff = 5 * time.Second
	DefaultMaxBackoff = 10 * time.Minute
	DefaultUserAgent  = "quake-mesh-feed/0.1"
	// MaxBody bounds the bytes read from one reply; all_day.geojson is
	// usually well under 1 MB.
	MaxBody = 32 << 20
)

// Poller fetches one feed URL. It is not safe for concurrent use: one node
// runs one Poller.
type Poller struct {
	URL    string
	Client *http.Client // nil means a client with a 30 s timeout
	// Keep, if set, decides which parsed events Poll returns; the rest are
	// counted as Dropped. PrimaryOf builds one from a ring.
	Keep       func(ingest.Tile) bool
	Interval   time.Duration // wait after a 200 or 304
	MinBackoff time.Duration // wait after the first failure in a row
	MaxBackoff time.Duration // cap on the doubling backoff and on Retry-After
	UserAgent  string
	// Now is used to read an HTTP-date Retry-After (nil means time.Now).
	Now func() time.Time

	lastModified string
	failures     int
}

// Result is what one Poll saw.
type Result struct {
	Status       int            // HTTP status, 0 when no reply arrived
	NotModified  bool           // 304: the feed has not changed since LastModified
	Events       []ingest.Event // parsed events Keep accepted
	Total        int            // events parsed from the body
	Dropped      int            // parsed events Keep rejected (another node's tiles)
	Skips        []ingest.Skip  // features that could not be parsed
	LastModified string         // the If-Modified-Since the next poll will send
	Failures     int            // failures in a row, including this poll
	RetryAfter   time.Duration  // parsed Retry-After of a 429 or 503, 0 if none
	Wait         time.Duration  // how long to wait before the next poll
}

// ErrRateLimited is returned (wrapped) for a 429 reply.
var ErrRateLimited = errors.New("rate limited")

// ErrMalformed is returned (wrapped) when a 200 body is not a GeoJSON
// FeatureCollection.
var ErrMalformed = errors.New("malformed feed body")

// LastModified returns the value the next request sends as If-Modified-Since.
func (p *Poller) LastModified() string { return p.lastModified }

// Poll sends one GET. It returns an error for anything but a 200 with a
// parsable body or a 304; the Result still says how long to wait.
func (p *Poller) Poll(ctx context.Context) (Result, error) {
	res, err := p.poll(ctx)
	if err != nil {
		p.failures++
		res.Wait = p.backoff()
		if res.RetryAfter > res.Wait {
			res.Wait = min(res.RetryAfter, p.maxBackoff())
		}
	} else {
		p.failures = 0
		res.Wait = p.interval()
	}
	res.Failures = p.failures
	res.LastModified = p.lastModified
	return res, err
}

func (p *Poller) poll(ctx context.Context) (Result, error) {
	var res Result
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.URL, nil)
	if err != nil {
		return res, err
	}
	ua := p.UserAgent
	if ua == "" {
		ua = DefaultUserAgent
	}
	req.Header.Set("User-Agent", ua)
	req.Header.Set("Accept", "application/geo+json, application/json")
	if p.lastModified != "" {
		req.Header.Set("If-Modified-Since", p.lastModified)
	}
	hc := p.Client
	if hc == nil {
		hc = &http.Client{Timeout: 30 * time.Second}
	}
	resp, err := hc.Do(req)
	if err != nil {
		return res, fmt.Errorf("GET %s: %w", p.URL, err)
	}
	defer func() {
		io.Copy(io.Discard, io.LimitReader(resp.Body, MaxBody))
		resp.Body.Close()
	}()
	res.Status = resp.StatusCode
	switch {
	case resp.StatusCode == http.StatusNotModified:
		res.NotModified = true
		return res, nil
	case resp.StatusCode == http.StatusTooManyRequests:
		res.RetryAfter = p.retryAfter(resp.Header.Get("Retry-After"))
		return res, fmt.Errorf("GET %s: %s: %w", p.URL, resp.Status, ErrRateLimited)
	case resp.StatusCode != http.StatusOK:
		if resp.StatusCode == http.StatusServiceUnavailable {
			res.RetryAfter = p.retryAfter(resp.Header.Get("Retry-After"))
		}
		return res, fmt.Errorf("GET %s: %s", p.URL, resp.Status)
	}
	evs, skips, err := ingest.ParseFeatureCollection(io.LimitReader(resp.Body, MaxBody))
	if err != nil {
		// Keep the old Last-Modified so the next poll fetches the body again.
		return res, fmt.Errorf("GET %s: %w: %v", p.URL, ErrMalformed, err)
	}
	res.Total, res.Skips = len(evs), skips
	for _, ev := range evs {
		if p.Keep == nil || p.Keep(ev.Tile) {
			res.Events = append(res.Events, ev)
		} else {
			res.Dropped++
		}
	}
	if lm := resp.Header.Get("Last-Modified"); lm != "" {
		p.lastModified = lm
	}
	return res, nil
}

// backoff is MinBackoff doubled for each failure in a row after the first,
// capped at MaxBackoff.
func (p *Poller) backoff() time.Duration {
	d, max := p.minBackoff(), p.maxBackoff()
	for i := 1; i < p.failures && d < max; i++ {
		d *= 2
	}
	return min(d, max)
}

// retryAfter parses delay-seconds or an HTTP-date; 0 if absent or invalid.
func (p *Poller) retryAfter(v string) time.Duration {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0
	}
	if s, err := strconv.Atoi(v); err == nil {
		if s < 0 {
			return 0
		}
		return time.Duration(s) * time.Second
	}
	t, err := http.ParseTime(v)
	if err != nil {
		return 0
	}
	now := time.Now
	if p.Now != nil {
		now = p.Now
	}
	if d := t.Sub(now()); d > 0 {
		return d
	}
	return 0
}

func (p *Poller) interval() time.Duration {
	if p.Interval > 0 {
		return p.Interval
	}
	return DefaultInterval
}

func (p *Poller) minBackoff() time.Duration {
	if p.MinBackoff > 0 {
		return p.MinBackoff
	}
	return DefaultMinBackoff
}

func (p *Poller) maxBackoff() time.Duration {
	if p.MaxBackoff > 0 {
		return p.MaxBackoff
	}
	return DefaultMaxBackoff
}

// Run polls until ctx ends, calling handle after every poll and waiting
// Result.Wait in between.
func (p *Poller) Run(ctx context.Context, handle func(Result, error)) {
	for {
		res, err := p.Poll(ctx)
		if ctx.Err() != nil {
			return
		}
		handle(res, err)
		t := time.NewTimer(res.Wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
	}
}

// PrimaryOf returns a Keep filter that accepts the tiles whose primary on rg
// is node. It reads the ring on every call, so it follows rebalances.
func PrimaryOf(rg *ring.Ring, node string) func(ingest.Tile) bool {
	return func(t ingest.Tile) bool { return rg.Primary(string(t)) == node }
}

// FeedKey is the ring key that decides which node polls url: one feed is
// one key, so a cluster that polls by ownership sends one request per
// interval however many nodes it has.
func FeedKey(url string) string { return "feed:" + url }

// OwnsFeed reports whether node is the primary of url's key on rg. It reads
// the ring on every call, so a rebalance moves the polling to another node.
func OwnsFeed(rg *ring.Ring, url, node string) bool { return rg.Primary(FeedKey(url)) == node }
