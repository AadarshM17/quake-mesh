package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"text/tabwriter"
	"time"

	"github.com/AadarshM17/quake-mesh/internal/cluster"
	"github.com/AadarshM17/quake-mesh/internal/feed"
	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/replicate"
)

// Polling strategies `quakectl load` compares.
const (
	modeIndependent  = "independent"   // every node polls and keeps the whole feed
	modeTileFiltered = "tile-filtered" // every node polls, keeps its primary tiles (quakectl poll)
	modeFeedOwned    = "feed-owned"    // only the ring owner of the feed polls; writes route by tile
)

// loadRow is what one strategy cost upstream over the simulated time.
type loadRow struct {
	Mode     string
	Pollers  int // nodes that sent at least one request
	Requests int // GETs the recorded feed received
	ByStatus map[int]int
	Features int   // events sent in 200 bodies
	Bytes    int64 // body bytes sent in 200 replies
	PerHour  float64
	Copies   int // event copies kept by pollers (distinct ids per poller, summed)
	Distinct int // distinct event ids seen
	Writes   int // quorum writes sent (cluster strategies)
	Failed   int // quorum writes that failed
	Verified int // distinct events a quorum read returned (cluster strategies)
}

type loadReport struct {
	Start    time.Time
	Duration time.Duration
	Rows     []loadRow
}

func (r *loadReport) row(mode string) loadRow {
	for _, row := range r.Rows {
		if row.Mode == mode {
			return row
		}
	}
	return loadRow{}
}

type loadOpts struct {
	nodes, vnodes int
	cfg           replicate.Config
	start         time.Time
	dur, every    time.Duration
}

func loadCmd(args []string, out io.Writer) (*loadReport, error) {
	fs := flag.NewFlagSet("load", flag.ContinueOnError)
	fs.SetOutput(out)
	data := fs.String("data", defaultData, "GeoJSON extract the recorded past-day feed is rebuilt from")
	nodes := fs.Int("nodes", 5, "number of nodes")
	vnodes := fs.Int("vnodes", 128, "virtual nodes per member")
	n := fs.Int("n", 3, "replicas per tile (N)")
	w := fs.Int("w", 2, "write quorum (W)")
	r := fs.Int("r", 2, "read quorum (R)")
	startFlag := fs.String("start", "", "simulated start time, RFC 3339 (default: 24 h after the first event, on the hour)")
	hours := fs.Float64("hours", 1, "simulated hours of polling")
	every := fs.Duration("every", feed.DefaultInterval, "poll interval of every poller")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if *nodes < 1 || *hours <= 0 || *every <= 0 {
		return nil, fmt.Errorf("-nodes, -hours and -every must be positive")
	}
	f, err := os.Open(*data)
	if err != nil {
		return nil, err
	}
	rec, err := feed.LoadRecording(f)
	f.Close()
	if err != nil {
		return nil, err
	}
	first, last := rec.Span()
	start := first.Add(24 * time.Hour).Truncate(time.Hour)
	if *startFlag != "" {
		if start, err = time.Parse(time.RFC3339, *startFlag); err != nil {
			return nil, fmt.Errorf("-start: %w", err)
		}
	}
	o := loadOpts{nodes: *nodes, vnodes: *vnodes, cfg: replicate.Config{N: *n, W: *w, R: *r, Timeout: 2 * time.Second},
		start: start, dur: time.Duration(*hours * float64(time.Hour)), every: *every}

	rep := &loadReport{Start: start, Duration: o.dur}
	for _, mode := range []string{modeIndependent, modeTileFiltered, modeFeedOwned} {
		row, err := runLoad(rec, mode, o)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", mode, err)
		}
		rep.Rows = append(rep.Rows, row)
	}

	fmt.Fprintf(out, "quake-mesh load: %d nodes, recorded past-day feed rebuilt from %s (%d events, %s to %s)\n",
		o.nodes, *data, rec.Len(), first.Format(time.RFC3339), last.Format(time.RFC3339))
	fmt.Fprintf(out, "simulated: %s from %s, every poller polls every %s with If-Modified-Since, starts staggered by %s\n",
		o.dur, start.Format(time.RFC3339), o.every, o.every/time.Duration(o.nodes))
	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "mode\tpollers\trequests\tper hour\t200\t304\tevents transferred\tbytes\tcopies kept\tdistinct\tquorum writes\tverified")
	for _, row := range rep.Rows {
		writes, verified := "-", "-"
		if row.Mode != modeIndependent {
			writes = fmt.Sprintf("%d (%d failed)", row.Writes, row.Failed)
			verified = fmt.Sprintf("%d/%d", row.Verified, row.Distinct)
		}
		fmt.Fprintf(tw, "%s\t%d\t%d\t%.1f\t%d\t%d\t%d\t%d\t%d\t%d\t%s\t%s\n", row.Mode, row.Pollers, row.Requests, row.PerHour,
			row.ByStatus[200], row.ByStatus[304], row.Features, row.Bytes, row.Copies, row.Distinct, writes, verified)
	}
	tw.Flush()
	ind, own := rep.row(modeIndependent), rep.row(modeFeedOwned)
	fmt.Fprintf(out, "independent / feed-owned: %s requests per hour, %s events transferred, %s bytes\n",
		ratio(float64(ind.Requests), float64(own.Requests)), ratio(float64(ind.Features), float64(own.Features)),
		ratio(float64(ind.Bytes), float64(own.Bytes)))
	for _, row := range rep.Rows[1:] {
		if row.Failed > 0 || row.Verified != row.Distinct {
			return rep, fmt.Errorf("%s did not verify: %d failed writes, %d/%d verified", row.Mode, row.Failed, row.Verified, row.Distinct)
		}
	}
	return rep, nil
}

func ratio(a, b float64) string {
	if b == 0 {
		return "n/a"
	}
	return fmt.Sprintf("%.2fx", a/b)
}

// runLoad serves rec at a simulated clock and lets every node poll it on its
// own schedule for o.dur. Polls run one at a time in simulated-time order,
// so a run is deterministic; only the clock is simulated, the requests are
// real HTTP to a local server.
func runLoad(rec *feed.Recording, mode string, o loadOpts) (loadRow, error) {
	var clock atomic.Int64 // simulated time, Unix nanoseconds; the server reads it
	srv := &feed.FeedServer{Rec: rec, Clock: func() time.Time { return time.Unix(0, clock.Load()).UTC() }}
	hs := httptest.NewServer(srv)
	defer hs.Close()

	ids := make([]string, o.nodes)
	var cl *cluster.Local
	if mode == modeIndependent {
		for i := range ids {
			ids[i] = fmt.Sprintf("n%d", i+1)
		}
	} else {
		var err error
		cl, err = cluster.Start(cluster.Options{Nodes: o.nodes, VNodes: o.vnodes, Config: o.cfg})
		if err != nil {
			return loadRow{}, err
		}
		defer cl.Close()
		for i, nd := range cl.Nodes {
			ids[i] = nd.ID
		}
	}

	type poller struct {
		id   string
		url  string // node API, cluster strategies
		p    *feed.Poller
		next time.Time
		sent int
		kept map[string]bool
	}
	ps := make([]*poller, o.nodes)
	for i, id := range ids {
		p := &feed.Poller{URL: hs.URL, Interval: o.every}
		if mode == modeTileFiltered {
			p.Keep = feed.PrimaryOf(cl.Ring, id)
		}
		ps[i] = &poller{id: id, p: p, next: o.start.Add(time.Duration(i) * o.every / time.Duration(o.nodes)), kept: map[string]bool{}}
		if cl != nil {
			ps[i].url = cl.Nodes[i].URL
		}
	}

	ctx := context.Background()
	end := o.start.Add(o.dur)
	row := loadRow{Mode: mode}
	latest := map[string]ingest.Event{}
	for {
		var cur *poller
		for _, p := range ps {
			if p.next.Before(end) && (cur == nil || p.next.Before(cur.next)) {
				cur = p
			}
		}
		if cur == nil {
			break
		}
		clock.Store(cur.next.UnixNano())
		if mode == modeFeedOwned && !feed.OwnsFeed(cl.Ring, hs.URL, cur.id) {
			// Not this node's feed: check ownership again next interval.
			cur.next = cur.next.Add(o.every)
			continue
		}
		res, err := cur.p.Poll(ctx)
		cur.sent++
		cur.next = cur.next.Add(res.Wait)
		if err != nil {
			continue
		}
		for _, ev := range res.Events {
			cur.kept[ev.ID] = true
			if cl == nil {
				continue
			}
			row.Writes++
			if _, err := cl.Client.WriteEvent(ctx, cur.url, ev); err != nil {
				row.Failed++
				continue
			}
			if old, ok := latest[ev.ID]; !ok || ev.Updated > old.Updated {
				latest[ev.ID] = ev
			}
		}
	}

	st := srv.Stats()
	row.Requests, row.ByStatus, row.Features, row.Bytes = st.Requests, st.ByStatus, st.Features, st.Bytes
	row.PerHour = float64(st.Requests) / o.dur.Hours()
	distinct := map[string]bool{}
	for _, p := range ps {
		if p.sent > 0 {
			row.Pollers++
		}
		row.Copies += len(p.kept)
		for id := range p.kept {
			distinct[id] = true
		}
	}
	row.Distinct = len(distinct)
	if cl != nil {
		i := 0
		for _, ev := range latest {
			nd := cl.Nodes[i%len(cl.Nodes)]
			i++
			rr, err := cl.Client.ReadEvent(ctx, nd.URL, ev.Tile, ev.ID)
			if err == nil && rr.Found && rr.Record.Event.Updated >= ev.Updated {
				row.Verified++
			}
		}
	}
	return row, nil
}
