package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"sort"
	"sync"
	"text/tabwriter"
	"time"

	"github.com/AadarshM17/quake-mesh/internal/cluster"
	"github.com/AadarshM17/quake-mesh/internal/feed"
	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/replicate"
)

// pollLine is one poll by one node.
type pollLine struct {
	Node         string
	Poll         int
	Status       int
	Total        int // events parsed from the body
	Kept         int // events in this node's primary tiles
	Written      int // kept events whose quorum write succeeded
	Skipped      int
	LastModified string
	Wait         time.Duration
	Err          string
}

// pollReport is what `quakectl poll` measured.
type pollReport struct {
	Lines      []pollLine
	Requests   int            // GETs sent to the feed, all nodes
	ByStatus   map[int]int    // replies by HTTP status (0: no reply)
	Distinct   int            // distinct event ids kept by any node
	Duplicates int            // event ids kept by more than one node
	KeptBy     map[string]int // distinct event ids kept per node
	Failed     int            // quorum writes that failed
	Verified   int            // kept events a quorum read returned at the polled revision or newer
}

func pollCmd(args []string, out io.Writer) (*pollReport, error) {
	fs := flag.NewFlagSet("poll", flag.ContinueOnError)
	fs.SetOutput(out)
	u := fs.String("url", feed.AllDay, "GeoJSON feed to poll")
	nodes := fs.Int("nodes", 5, "number of nodes; each polls the feed and keeps its primary tiles")
	vnodes := fs.Int("vnodes", 128, "virtual nodes per member")
	n := fs.Int("n", 3, "replicas per tile (N)")
	w := fs.Int("w", 2, "write quorum (W)")
	r := fs.Int("r", 2, "read quorum (R)")
	polls := fs.Int("polls", 2, "polls per node")
	every := fs.Duration("every", 10*time.Second, "wait after a 200 or 304")
	minBackoff := fs.Duration("min-backoff", feed.DefaultMinBackoff, "wait after the first failure in a row (doubles per failure)")
	maxBackoff := fs.Duration("max-backoff", time.Minute, "cap on the backoff and on Retry-After")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if *polls < 1 {
		return nil, fmt.Errorf("-polls must be at least 1")
	}
	cfg := replicate.Config{N: *n, W: *w, R: *r, Timeout: 2 * time.Second}
	cl, err := cluster.Start(cluster.Options{Nodes: *nodes, VNodes: *vnodes, Config: cfg})
	if err != nil {
		return nil, err
	}
	defer cl.Close()
	ctx := context.Background()

	var (
		mu     sync.Mutex
		lines  []pollLine
		latest = map[string]ingest.Event{} // newest version kept of each id
		keptBy = map[string]map[string]bool{}
		failed int
		wg     sync.WaitGroup
	)
	for _, nd := range cl.Nodes {
		wg.Add(1)
		go func(nd *cluster.Node) {
			defer wg.Done()
			p := &feed.Poller{URL: *u, Keep: feed.PrimaryOf(cl.Ring, nd.ID), Interval: *every,
				MinBackoff: *minBackoff, MaxBackoff: *maxBackoff}
			for i := 1; i <= *polls; i++ {
				res, err := p.Poll(ctx)
				ln := pollLine{Node: nd.ID, Poll: i, Status: res.Status, Total: res.Total, Kept: len(res.Events),
					Skipped: len(res.Skips), LastModified: res.LastModified, Wait: res.Wait}
				if err != nil {
					ln.Err = err.Error()
				}
				for _, ev := range res.Events {
					_, werr := cl.Client.WriteEvent(ctx, nd.URL, ev)
					mu.Lock()
					if werr != nil {
						failed++
					} else {
						ln.Written++
						if old, ok := latest[ev.ID]; !ok || ev.Updated > old.Updated {
							latest[ev.ID] = ev
						}
					}
					if keptBy[ev.ID] == nil {
						keptBy[ev.ID] = map[string]bool{}
					}
					keptBy[ev.ID][nd.ID] = true
					mu.Unlock()
				}
				mu.Lock()
				lines = append(lines, ln)
				mu.Unlock()
				if i < *polls {
					time.Sleep(res.Wait)
				}
			}
		}(nd)
	}
	wg.Wait()

	rep := &pollReport{ByStatus: map[int]int{}, KeptBy: map[string]int{}, Failed: failed, Distinct: len(keptBy)}
	sort.Slice(lines, func(i, j int) bool {
		if lines[i].Poll != lines[j].Poll {
			return lines[i].Poll < lines[j].Poll
		}
		return lines[i].Node < lines[j].Node
	})
	rep.Lines = lines
	for _, ln := range lines {
		rep.Requests++
		rep.ByStatus[ln.Status]++
	}
	for _, by := range keptBy {
		if len(by) > 1 {
			rep.Duplicates++
		}
		for id := range by {
			rep.KeptBy[id]++
		}
	}
	i := 0
	for _, ev := range latest {
		node := cl.Nodes[i%len(cl.Nodes)]
		i++
		rr, err := cl.Client.ReadEvent(ctx, node.URL, ev.Tile, ev.ID)
		if err == nil && rr.Found && rr.Record.Event.Updated >= ev.Updated {
			rep.Verified++
		}
	}

	fmt.Fprintf(out, "quake-mesh poll: %d nodes, N=%d W=%d R=%d, %d polls per node\n", *nodes, cfg.N, cfg.W, cfg.R, *polls)
	fmt.Fprintf(out, "feed:    %s\n", *u)
	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "poll\tnode\tstatus\tevents\tkept (primary)\twritten\tskipped\tLast-Modified\tnext poll in\terror")
	for _, ln := range lines {
		errText := ln.Err
		if errText == "" {
			errText = "-"
		}
		fmt.Fprintf(tw, "%d\t%s\t%d\t%d\t%d\t%d\t%d\t%s\t%s\t%s\n", ln.Poll, ln.Node, ln.Status, ln.Total, ln.Kept,
			ln.Written, ln.Skipped, ln.LastModified, ln.Wait, errText)
	}
	tw.Flush()
	codes := make([]int, 0, len(rep.ByStatus))
	for c := range rep.ByStatus {
		codes = append(codes, c)
	}
	sort.Ints(codes)
	fmt.Fprintf(out, "requests: %d GETs to the feed;", rep.Requests)
	for _, c := range codes {
		fmt.Fprintf(out, " %d x %d", rep.ByStatus[c], c)
	}
	fmt.Fprintln(out)
	fmt.Fprintf(out, "kept:    %d distinct events, %d kept by more than one node;", rep.Distinct, rep.Duplicates)
	for _, nd := range cl.Nodes {
		fmt.Fprintf(out, " %s %d", nd.ID, rep.KeptBy[nd.ID])
	}
	fmt.Fprintln(out)
	fmt.Fprintf(out, "verify:  %d/%d quorum reads returned the polled revision or newer, %d writes failed\n",
		rep.Verified, len(latest), rep.Failed)
	if rep.Duplicates > 0 || rep.Failed > 0 || rep.Verified != len(latest) {
		return rep, fmt.Errorf("poll did not verify: %d duplicates, %d failed writes, %d/%d verified",
			rep.Duplicates, rep.Failed, rep.Verified, len(latest))
	}
	return rep, nil
}
