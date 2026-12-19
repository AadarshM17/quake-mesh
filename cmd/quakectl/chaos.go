package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/AadarshM17/quake-mesh/internal/replay"
	"github.com/AadarshM17/quake-mesh/internal/replicate"
	"github.com/AadarshM17/quake-mesh/internal/scenario"
	"github.com/AadarshM17/quake-mesh/internal/stats"
)

// chaosSummary aggregates the runs of `quakectl chaos`.
type chaosSummary struct {
	Runs                     []scenario.Result
	ConvergeP50, ConvergeP99 time.Duration
	RoundsP50, RoundsP99     int
	RejoinP50, RejoinP99     int
	DivergentP50             int
	DivergentMax             int
	Acked                    int
	Lost                     int
	UnderReplicated          int
	NotConverged             int
	// Reads sums the read probes of every run, by read quorum; each probe's
	// Sides are in the order of the partition groups.
	Reads []scenario.ReadProbe
	// SideNames labels the partition groups in the reads table.
	SideNames []string
}

// chaosCmd runs seeded partition, heal and crash scenarios. With one run it
// prints the timeline; with several it prints one row per seed and the
// percentiles.
func chaosCmd(args []string, out io.Writer) (*chaosSummary, error) {
	fs := flag.NewFlagSet("chaos", flag.ContinueOnError)
	fs.SetOutput(out)
	data := fs.String("data", defaultData, "USGS GeoJSON file to write")
	seed := fs.Int64("seed", 7, "first seed")
	runs := fs.Int("runs", 1, "number of runs, seeds seed..seed+runs-1")
	partition := fs.String("partition", "2/3", `partition group sizes, e.g. 2/3 or 1/4; "none" for no split`)
	crash := fs.Bool("crash", true, "crash one seeded node halfway through the split and restart it with an empty store at the heal")
	nodes := fs.Int("nodes", 5, "number of nodes")
	n := fs.Int("n", 3, "replicas per tile (N)")
	w := fs.Int("w", 2, "write quorum (W)")
	r := fs.Int("r", 2, "read quorum (R)")
	healthy := fs.Int("healthy", 250, "events written before the split")
	every := fs.Int("every", 50, "writes between protocol rounds while writing")
	maxRounds := fs.Int("max-rounds", 200, "give up converging after this many rounds")
	reads := fs.String("reads", "1,2", `read quorums to probe at the end of the split, e.g. 1,2; "none" to skip`)
	timeline := fs.Bool("timeline", false, "print the timeline of every run (always on for a single run)")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if *runs < 1 {
		return nil, fmt.Errorf("-runs must be at least 1")
	}
	split, err := scenario.ParseSplit(*partition)
	if err != nil {
		return nil, err
	}
	q := replicate.Config{N: *n, W: *w, R: *r, Timeout: 2 * time.Second}
	if err := q.Validate(); err != nil {
		return nil, err
	}
	readQuorums, err := parseQuorums(*reads, q.N)
	if err != nil {
		return nil, err
	}
	evs, _, err := replay.Load(*data)
	if err != nil {
		return nil, err
	}

	fmt.Fprintf(out, "quake-mesh chaos: %d nodes, N=%d W=%d R=%d, partition %s, crash %v, %d events (%d before the split), seeds %d-%d\n",
		*nodes, q.N, q.W, q.R, *partition, *crash, len(evs), *healthy, *seed, *seed+int64(*runs)-1)
	sum := &chaosSummary{}
	ctx := context.Background()
	for i := 0; i < *runs; i++ {
		cfg := scenario.Config{Seed: *seed + int64(i), Nodes: *nodes, Split: split, Crash: *crash, Quorum: q,
			Events: evs, Healthy: *healthy, RoundEvery: *every, MaxRounds: *maxRounds, ReadQuorums: readQuorums}
		if *runs == 1 || *timeline {
			fmt.Fprintf(out, "\nseed %d timeline:\n", cfg.Seed)
			cfg.Timeline = out
		}
		res, err := scenario.Run(ctx, cfg)
		if err != nil && res.Writes == 0 {
			return nil, err // a config error, not a measured outcome
		}
		sum.Runs = append(sum.Runs, res)
	}
	sum.summarise()
	sum.SideNames = sideNames(split, *nodes, sum.Runs)
	sum.print(out)
	if sum.Lost > 0 || sum.UnderReplicated > 0 || sum.NotConverged > 0 {
		return sum, fmt.Errorf("%d lost acknowledged writes, %d under-replicated, %d runs not converged",
			sum.Lost, sum.UnderReplicated, sum.NotConverged)
	}
	return sum, nil
}

func (s *chaosSummary) summarise() {
	var conv []time.Duration
	var rounds, rejoin, div []int
	for _, r := range s.Runs {
		for i, p := range r.Reads {
			if i == len(s.Reads) {
				s.Reads = append(s.Reads, scenario.ReadProbe{R: p.R, Sides: make([]scenario.ReadTally, len(p.Sides))})
			}
			for g, t := range p.Sides {
				s.Reads[i].Sides[g].Merge(t)
			}
			s.Reads[i].All.Merge(p.All)
		}
		s.Acked += r.Acked
		s.Lost += r.Lost
		s.UnderReplicated += r.UnderReplicated
		div = append(div, r.DivergentEvents)
		s.DivergentMax = max(s.DivergentMax, r.DivergentEvents)
		if !r.Converged {
			s.NotConverged++
			continue
		}
		conv = append(conv, r.Converge)
		rounds = append(rounds, r.Rounds)
		if r.MembershipRounds >= 0 {
			rejoin = append(rejoin, r.MembershipRounds)
		}
	}
	s.ConvergeP50, s.ConvergeP99 = stats.Percentile(conv, 50), stats.Percentile(conv, 99)
	s.RoundsP50, s.RoundsP99 = stats.PercentileInt(rounds, 50), stats.PercentileInt(rounds, 99)
	s.RejoinP50, s.RejoinP99 = stats.PercentileInt(rejoin, 50), stats.PercentileInt(rejoin, 99)
	s.DivergentP50 = stats.PercentileInt(div, 50)
}

func (s *chaosSummary) print(out io.Writer) {
	fmt.Fprintln(out)
	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', tabwriter.AlignRight)
	fmt.Fprintln(tw, "seed\tsplit\tcrash\tacked\tfailed\tdivergent at heal\tpairs differing\trounds\tconverge s\tall alive\tlost\t")
	for _, r := range s.Runs {
		var groups []string
		for _, g := range r.Groups {
			groups = append(groups, strings.Join(g.Nodes, ","))
		}
		split, crashed, rounds := strings.Join(groups, "|"), r.Crashed, fmt.Sprint(r.Rounds)
		if split == "" {
			split = "-"
		}
		if crashed == "" {
			crashed = "-"
		}
		if !r.Converged {
			rounds = ">" + rounds
		}
		alive := fmt.Sprint(r.MembershipRounds)
		if r.MembershipRounds < 0 {
			alive = "never"
		}
		fmt.Fprintf(tw, "%d\t%s\t%s\t%d\t%d\t%d\t%d/%d\t%s\t%.3f\t%s\t%d\t\n", r.Seed, split, crashed, r.Acked, r.Failed,
			r.DivergentEvents, r.DivergentPairs, r.Pairs, rounds, r.Converge.Seconds(), alive, r.Lost)
	}
	tw.Flush()
	fmt.Fprintf(out, "\n%d runs: convergence p50 %.3fs p99 %.3fs (rounds back to back), p50 %d p99 %d rounds; every node sees every node alive after p50 %d p99 %d rounds\n",
		len(s.Runs), s.ConvergeP50.Seconds(), s.ConvergeP99.Seconds(), s.RoundsP50, s.RoundsP99, s.RejoinP50, s.RejoinP99)
	fmt.Fprintf(out, "divergence at heal: p50 %d, max %d events whose owners differ\n", s.DivergentP50, s.DivergentMax)
	fmt.Fprintf(out, "lost acknowledged writes: %d of %d (under-replicated: %d, not converged: %d runs)\n",
		s.Lost, s.Acked, s.UnderReplicated, s.NotConverged)
	s.printReads(out)
}

// printReads prints the read probe: per read quorum and side, the share of
// GETs answered and the share of answers that were stale.
func (s *chaosSummary) printReads(out io.Writer) {
	if len(s.Reads) == 0 {
		return
	}
	fmt.Fprintf(out, "\nreads during the split (every acknowledged write read once from each side, before the heal; stale = older than the acknowledged write or not found):\n")
	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', tabwriter.AlignRight)
	fmt.Fprintln(tw, "R\tside\tGETs\tanswered\tanswered %\tstale\tstale % of answered\t")
	row := func(r int, side string, t scenario.ReadTally) {
		fmt.Fprintf(tw, "%d\t%s\t%d\t%d\t%s\t%d\t%s\t\n", r, side, t.GETs, t.Answered, pct(t.Answered, t.GETs), t.Stale, pct(t.Stale, t.Answered))
	}
	for _, p := range s.Reads {
		for g, t := range p.Sides {
			row(p.R, s.SideNames[g], t)
		}
		if len(p.Sides) > 1 {
			row(p.R, "all", p.All)
		}
	}
	tw.Flush()
}

func pct(a, b int) string {
	if b == 0 {
		return "-"
	}
	return fmt.Sprintf("%.1f", 100*float64(a)/float64(b))
}

// sideNames labels the partition groups: their size, plus their members
// when there is a single run.
func sideNames(split []int, nodes int, runs []scenario.Result) []string {
	if len(split) == 0 {
		split = []int{nodes}
	}
	names := make([]string, len(split))
	for g, k := range split {
		names[g] = fmt.Sprintf("%d nodes", k)
		if k == 1 {
			names[g] = "1 node"
		}
		if len(runs) == 1 && g < len(runs[0].Groups) {
			names[g] += " {" + strings.Join(runs[0].Groups[g].Nodes, ",") + "}"
		}
	}
	return names
}

// parseQuorums reads a list of read quorums such as "1,2".
func parseQuorums(s string, n int) ([]int, error) {
	if s == "" || s == "none" {
		return nil, nil
	}
	var out []int
	for _, p := range strings.Split(s, ",") {
		var r int
		if _, err := fmt.Sscanf(p, "%d", &r); err != nil || fmt.Sprint(r) != p || r < 1 || r > n {
			return nil, fmt.Errorf("bad -reads %q: want read quorums from 1 to N=%d, e.g. 1,2", s, n)
		}
		out = append(out, r)
	}
	return out, nil
}
