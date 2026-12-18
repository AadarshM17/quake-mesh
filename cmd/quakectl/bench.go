package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"sync"
	"text/tabwriter"
	"time"

	"github.com/AadarshM17/quake-mesh/internal/cluster"
	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/replay"
	"github.com/AadarshM17/quake-mesh/internal/replicate"
	"github.com/AadarshM17/quake-mesh/internal/stats"
)

// benchResult is one measured operation type.
type benchResult struct {
	Op        string
	Ops       int
	Failed    int
	Elapsed   time.Duration
	Latencies []time.Duration
}

func (b benchResult) throughput() float64 {
	if b.Elapsed <= 0 {
		return 0
	}
	return float64(b.Ops-b.Failed) / b.Elapsed.Seconds()
}

// benchCmd measures client-observed latency of quorum writes and reads on a
// local cluster, using the events of the extract as the workload. Rounds
// after the first rewrite the same records: the store does not change, but
// every write still fans out to N replicas and waits for W acks.
func benchCmd(args []string, out io.Writer) ([]benchResult, error) {
	fs := flag.NewFlagSet("bench", flag.ContinueOnError)
	fs.SetOutput(out)
	data := fs.String("data", defaultData, "USGS GeoJSON file used as the workload")
	nodes := fs.Int("nodes", 5, "number of nodes")
	n := fs.Int("n", 3, "replicas per tile (N)")
	w := fs.Int("w", 2, "write quorum (W)")
	r := fs.Int("r", 2, "read quorum (R)")
	rounds := fs.Int("rounds", 3, "passes over the extract for writes and for reads")
	workers := fs.Int("workers", 8, "concurrent clients")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	cfg := replicate.Config{N: *n, W: *w, R: *r, Timeout: 2 * time.Second}
	evs, _, err := replay.Load(*data)
	if err != nil {
		return nil, err
	}
	cl, err := cluster.Start(cluster.Options{Nodes: *nodes, Config: cfg})
	if err != nil {
		return nil, err
	}
	defer cl.Close()
	ctx := context.Background()

	write := benchResult{Op: "quorum write"}
	start := time.Now()
	for i := 0; i < *rounds; i++ {
		rep := replay.Run(ctx, evs, cl.Ring, *workers, func(ctx context.Context, node string, ev ingest.Event) error {
			_, err := cl.Client.WriteEvent(ctx, cl.Node(node).URL, ev)
			return err
		})
		write.Ops += rep.Events
		write.Failed += rep.Failed
		write.Latencies = append(write.Latencies, rep.Latency...)
	}
	write.Elapsed = time.Since(start)

	read := benchResult{Op: "quorum read"}
	var mu sync.Mutex
	jobs := make(chan int)
	var wg sync.WaitGroup
	start = time.Now()
	for k := 0; k < *workers; k++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				ev := evs[i%len(evs)]
				node := cl.Nodes[i%len(cl.Nodes)]
				t0 := time.Now()
				rr, err := cl.Client.ReadEvent(ctx, node.URL, ev.Tile, ev.ID)
				d := time.Since(t0)
				mu.Lock()
				if err != nil || !rr.Found {
					read.Failed++
				} else {
					read.Latencies = append(read.Latencies, d)
				}
				mu.Unlock()
			}
		}()
	}
	total := *rounds * len(evs)
	for i := 0; i < total; i++ {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	read.Elapsed = time.Since(start)
	read.Ops = total

	results := []benchResult{write, read}
	fmt.Fprintf(out, "quake-mesh bench: %d nodes, N=%d W=%d R=%d, %d clients, %d rounds over %d events\n",
		*nodes, cfg.N, cfg.W, cfg.R, *workers, *rounds, len(evs))
	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', tabwriter.AlignRight)
	fmt.Fprintln(tw, "operation\tops\tfailed\tops/s\tp50\tp99\tmean\t")
	for _, b := range results {
		fmt.Fprintf(tw, "%s\t%d\t%d\t%.0f\t%s\t%s\t%s\t\n", b.Op, b.Ops, b.Failed, b.throughput(),
			fmtDur(stats.Percentile(b.Latencies, 50)), fmtDur(stats.Percentile(b.Latencies, 99)), fmtDur(stats.Mean(b.Latencies)))
	}
	tw.Flush()
	return results, nil
}

func fmtDur(d time.Duration) string {
	return fmt.Sprintf("%.2fms", float64(d)/float64(time.Millisecond))
}
