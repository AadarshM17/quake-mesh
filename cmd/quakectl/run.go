package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"text/tabwriter"
	"time"

	"github.com/AadarshM17/quake-mesh/internal/cluster"
	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/replay"
	"github.com/AadarshM17/quake-mesh/internal/replicate"
)

// runReport is what `quakectl run` measured.
type runReport struct {
	Events       int // USGS events in the extract
	Derived      int // derived older versions also replayed (-derived), not USGS data
	Skipped      int
	Failed       int
	Elapsed      time.Duration
	Verified     int // quorum reads that returned the replayed revision
	Copies       int // replica copies across all node stores
	PerNode      map[string]int
	StoredByNode map[string]int
	PrimaryTiles map[string]int
	Aliases      int         // ids resolving to another event's record, summed over nodes
	DupsBefore   replay.Dups // records a store keyed by event id alone would hold for the writes
	DupsAfter    replay.Dups // records the node stores hold, summed over nodes
	State        string      // sha256 over every node's records, in node order
}

func runCmd(args []string, out io.Writer) (*runReport, error) {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	fs.SetOutput(out)
	data := fs.String("data", defaultData, "USGS GeoJSON file to replay")
	nodes := fs.Int("nodes", 5, "number of nodes")
	vnodes := fs.Int("vnodes", 128, "virtual nodes per member")
	n := fs.Int("n", 3, "replicas per tile (N)")
	w := fs.Int("w", 2, "write quorum (W)")
	r := fs.Int("r", 2, "read quorum (R)")
	workers := fs.Int("workers", 8, "concurrent replay workers")
	derived := fs.Bool("derived", false, "also replay DERIVED older single-network versions of each multi-network event (not USGS data)")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	cfg := replicate.Config{N: *n, W: *w, R: *r, Timeout: 2 * time.Second}

	evs, skips, err := replay.Load(*data)
	if err != nil {
		return nil, err
	}
	cl, err := cluster.Start(cluster.Options{Nodes: *nodes, VNodes: *vnodes, Config: cfg})
	if err != nil {
		return nil, err
	}
	defer cl.Close()
	ctx := context.Background()

	writes, nDerived := evs, 0
	if *derived {
		writes, nDerived = replay.WithDerived(evs)
	}
	rep := replay.Run(ctx, writes, cl.Ring, *workers, func(ctx context.Context, node string, ev ingest.Event) error {
		_, err := cl.Client.WriteEvent(ctx, cl.Node(node).URL, ev)
		return err
	})

	res := &runReport{
		Events: len(evs), Derived: nDerived, Skipped: len(skips), Failed: rep.Failed, Elapsed: rep.Elapsed,
		PerNode: rep.PerNode, StoredByNode: map[string]int{}, PrimaryTiles: map[string]int{},
	}
	// Writes return after W acks; give the remaining replica writes a moment.
	want := len(evs) * min(cfg.N, *nodes)
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if res.Copies = countCopies(cl, evs); res.Copies >= want {
			break
		}
	}
	for i, ev := range evs {
		node := cl.Nodes[i%len(cl.Nodes)]
		rr, err := cl.Client.ReadEvent(ctx, node.URL, ev.Tile, ev.ID)
		if err == nil && rr.Found && rr.Record.Event.Updated == ev.Updated {
			res.Verified++
		}
	}
	for _, t := range ingest.AllTiles() {
		res.PrimaryTiles[cl.Ring.Primary(string(t))]++
	}
	group, _ := replay.Quakes(writes)
	res.DupsBefore = replay.WithoutMerging(writes)
	for _, nd := range cl.Nodes {
		st := nd.Store.Stats()
		res.StoredByNode[nd.ID] = st.Events
		res.Aliases += st.Aliases
		var held []ingest.Event
		for _, rec := range nd.Store.All() {
			held = append(held, rec.Event)
		}
		d := replay.Held(held, group)
		res.DupsAfter.Records += d.Records
		res.DupsAfter.Quakes += d.Quakes
		res.DupsAfter.Duplicates += d.Duplicates
	}
	res.State = stateHash(cl)

	fmt.Fprintf(out, "quake-mesh run: %d nodes, N=%d W=%d R=%d, %d vnodes\n", *nodes, cfg.N, cfg.W, cfg.R, *vnodes)
	fmt.Fprintf(out, "data:    %s (%d events, %d skipped)\n", *data, res.Events, res.Skipped)
	if *derived {
		fmt.Fprintf(out, "derived: +%d older single-network versions built from the ids lists (DERIVED, not USGS data)\n", res.Derived)
	}
	ok := len(writes) - res.Failed
	fmt.Fprintf(out, "replay:  %d quorum writes in %.3fs (%.0f writes/s), %d failed\n",
		ok, res.Elapsed.Seconds(), float64(ok)/res.Elapsed.Seconds(), res.Failed)
	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', tabwriter.AlignRight)
	fmt.Fprintln(tw, "node\tprimary tiles\tevents ingested\tevents stored\t")
	for _, nd := range cl.Nodes {
		fmt.Fprintf(tw, "%s\t%d\t%d\t%d\t\n", nd.ID, res.PrimaryTiles[nd.ID], res.PerNode[nd.ID], res.StoredByNode[nd.ID])
	}
	tw.Flush()
	fmt.Fprintf(out, "copies:  %d replica copies (%.2f per event)\n", res.Copies, float64(res.Copies)/float64(max(res.Events, 1)))
	b, a := res.DupsBefore, res.DupsAfter
	fmt.Fprintf(out, "dups:    without id merging %d records for %d quakes, %d duplicates (%.1f%%); stored: %d duplicates in %d records on %d nodes (%.1f%%)\n",
		b.Records, b.Quakes, b.Duplicates, 100*b.Rate(), a.Duplicates, a.Records, len(cl.Nodes), 100*a.Rate())
	fmt.Fprintf(out, "verify:  %d/%d quorum reads returned the replayed revision\n", res.Verified, res.Events)
	fmt.Fprintf(out, "state:   %d aliases, sha256 %s\n", res.Aliases, res.State[:16])
	if res.Failed > 0 || res.Verified != res.Events {
		return res, fmt.Errorf("run did not verify: %d failed writes, %d/%d verified", res.Failed, res.Verified, res.Events)
	}
	return res, nil
}

// countCopies counts node stores that hold each event at its replayed
// revision or newer (an older derived version does not count).
func countCopies(cl *cluster.Local, evs []ingest.Event) int {
	c := 0
	for _, nd := range cl.Nodes {
		for _, ev := range evs {
			if r, ok := nd.Store.Get(ev.ID); ok && r.Event.Updated >= ev.Updated {
				c++
			}
		}
	}
	return c
}

// stateHash fingerprints the cluster's final state: every node's records,
// alias lists included, in node order.
func stateHash(cl *cluster.Local) string {
	h := sha256.New()
	enc := json.NewEncoder(h)
	for _, nd := range cl.Nodes {
		enc.Encode(nd.ID)
		enc.Encode(nd.Store.All())
	}
	return hex.EncodeToString(h.Sum(nil))
}
