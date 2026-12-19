package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/AadarshM17/quake-mesh/internal/api"
	"github.com/AadarshM17/quake-mesh/internal/gossip"
	"github.com/AadarshM17/quake-mesh/internal/replay"
)

// replayReport is what one quakectl replay call wrote.
type replayReport struct {
	From, To   int // events [From, To) of the extract, in origin-time order
	Total      int // events in the extract
	Acked      int
	Failed     int
	PerNode    map[string]int // acknowledged writes coordinated by each node
	FirstError string
	Elapsed    time.Duration
}

// replayCmd writes a slice of the extract, in origin-time order, into a
// running multi-process cluster: each event through the next -through
// node in turn, one quorum write at a time.
func replayCmd(args []string, out io.Writer) (*replayReport, error) {
	fs := flag.NewFlagSet("replay", flag.ContinueOnError)
	fs.SetOutput(out)
	peers := fs.String("peers", defaultPeers, "comma-separated id=base-URL list of the cluster's nodes")
	through := fs.String("through", "", "comma-separated node ids to write through, in turn (default: every peer)")
	data := fs.String("data", defaultData, "USGS GeoJSON file to replay")
	from := fs.Int("from", 0, "index of the first event to write (events sorted by origin time)")
	count := fs.Int("count", 0, "events to write (0: through the end)")
	wait := fs.Duration("wait", 0, "first wait up to this long for every node to answer and see every peer alive (0: do not wait)")
	timeout := fs.Duration("timeout", 5*time.Second, "per-request timeout")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	pm, err := parsePeers(*peers)
	if err != nil {
		return nil, err
	}
	if len(pm) == 0 {
		return nil, fmt.Errorf("-peers is empty")
	}
	var via []string
	if *through == "" {
		for id := range pm {
			via = append(via, id)
		}
		sort.Strings(via)
	} else {
		for _, id := range strings.Split(*through, ",") {
			id = strings.TrimSpace(id)
			if id == "" {
				continue
			}
			if _, ok := pm[id]; !ok {
				return nil, fmt.Errorf("-through: %q is not in -peers", id)
			}
			via = append(via, id)
		}
		if len(via) == 0 {
			return nil, fmt.Errorf("-through is empty")
		}
	}
	evs, _, err := replay.Load(*data)
	if err != nil {
		return nil, err
	}
	if *from < 0 || *from > len(evs) {
		return nil, fmt.Errorf("-from %d: the extract has %d events", *from, len(evs))
	}
	if *count < 0 {
		return nil, fmt.Errorf("-count %d is negative", *count)
	}
	to := len(evs)
	if *count > 0 && *from+*count < to {
		to = *from + *count
	}

	c := api.NewClient(&http.Client{Timeout: *timeout}, pm)
	ctx := context.Background()
	if *wait > 0 {
		if err := waitAlive(ctx, c, pm, *wait); err != nil {
			return nil, err
		}
	}

	rep := &replayReport{From: *from, To: to, Total: len(evs), PerNode: map[string]int{}}
	start := time.Now()
	for i := *from; i < to; i++ {
		id := via[(i-*from)%len(via)]
		res, err := c.WriteEvent(ctx, pm[id], evs[i])
		if err == nil && res.Acks < 1 {
			err = fmt.Errorf("no acks")
		}
		if err != nil {
			rep.Failed++
			if rep.FirstError == "" {
				rep.FirstError = fmt.Sprintf("%s through %s: %v", evs[i].ID, id, err)
			}
			continue
		}
		rep.Acked++
		rep.PerNode[id]++
	}
	rep.Elapsed = time.Since(start)

	span := "no events"
	if to > *from {
		span = fmt.Sprintf("origin %s to %s", fmtOrigin(evs[*from].Time), fmtOrigin(evs[to-1].Time))
	}
	fmt.Fprintf(out, "replay events %d-%d of %d (%s) through %s: %d acknowledged, %d failed, %.2fs\n",
		*from+1, to, len(evs), span, strings.Join(via, ","), rep.Acked, rep.Failed, rep.Elapsed.Seconds())
	if rep.FirstError != "" {
		fmt.Fprintf(out, "first failure: %s\n", rep.FirstError)
	}
	return rep, nil
}

func fmtOrigin(ms int64) string {
	return time.UnixMilli(ms).UTC().Format("2006-01-02 15:04Z")
}

// waitAlive polls every node until each answers and its gossip view holds
// every peer alive.
func waitAlive(ctx context.Context, c *api.Client, peers map[string]string, d time.Duration) error {
	deadline := time.Now().Add(d)
	for {
		err := allAlive(ctx, c, peers)
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("cluster not ready after %v: %v", d, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func allAlive(ctx context.Context, c *api.Client, peers map[string]string) error {
	for id, u := range peers {
		st, err := c.Status(ctx, u)
		if err != nil {
			return fmt.Errorf("%s: %v", id, err)
		}
		alive := 0
		for _, m := range st.Membership {
			if _, ok := peers[m.ID]; ok && m.State == gossip.Alive {
				alive++
			}
		}
		if alive != len(peers) {
			return fmt.Errorf("%s sees %d of %d peers alive", id, alive, len(peers))
		}
	}
	return nil
}
