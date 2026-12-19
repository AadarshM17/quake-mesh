package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/AadarshM17/quake-mesh/internal/api"
	"github.com/AadarshM17/quake-mesh/internal/ingest"
)

// defaultPeers is the docker compose cluster as seen from the host.
const defaultPeers = "n1=http://localhost:7001,n2=http://localhost:7002,n3=http://localhost:7003,n4=http://localhost:7004,n5=http://localhost:7005"

// totalTiles is the number of 1-degree tiles on the ring.
var totalTiles = len(ingest.AllTiles())

// statusCmd prints one node's GET /cluster/status as text.
func statusCmd(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("status", flag.ContinueOnError)
	fs.SetOutput(out)
	addr := fs.String("addr", "http://localhost:7001", "base URL of the node to ask")
	timeout := fs.Duration("timeout", 2*time.Second, "request timeout")
	if err := fs.Parse(args); err != nil {
		return err
	}
	c := api.NewClient(&http.Client{Timeout: *timeout}, nil)
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	st, err := c.Status(ctx, strings.TrimRight(*addr, "/"))
	if err != nil {
		return err
	}
	renderStatus(out, st)
	return nil
}

// renderStatus writes one node's view of the cluster.
func renderStatus(w io.Writer, st api.Status) {
	fmt.Fprintf(w, "node %s  ring v%d  N=%d W=%d R=%d\n", st.Node, st.RingVersion, st.Config.N, st.Config.W, st.Config.R)
	fmt.Fprintf(w, "store: %s events, %s tiles, %s aliases\n", commas(st.Store.Events), commas(st.Store.Tiles), commas(st.Store.Aliases))
	fmt.Fprintf(w, "primary for %s of %s tiles (%s%%)\n", commas(st.PrimaryTiles), commas(totalTiles), pct(st.PrimaryTiles, totalTiles))

	states := map[string]string{}
	for _, m := range st.Membership {
		states[m.ID] = fmt.Sprintf("%s (inc %d)", m.State, m.Incarnation)
	}
	fmt.Fprintln(w, "\nmember  primary  owned   state")
	for _, m := range st.Members {
		state := states[m]
		if state == "" {
			state = "-"
		}
		sh := st.Ownership[m]
		fmt.Fprintf(w, "%-6s  %7s  %6s  %s\n", m, commas(sh.Primary), commas(sh.Owned), state)
	}
	fmt.Fprintln(w)
	if h := st.Hints; h != nil {
		fmt.Fprintf(w, "hints: %d pending (max %d), %d stored, %d delivered, %d dropped%s\n",
			h.Pending, h.Max, h.Stored, h.Delivered, h.Dropped, byTarget(h.ByTarget))
	}
	if r := st.ReadRepair; r != nil {
		fmt.Fprintf(w, "read repair: %d reads, %d repaired, %d failed\n", r.Reads, r.Repaired, r.Failed)
	}
	if a := st.AntiEntropy; a != nil {
		fmt.Fprintf(w, "anti-entropy: %d syncs, %d equal, %d pulled, %d pushed, %d failed\n", a.Syncs, a.Equal, a.Pulled, a.Pushed, a.Failed)
	}
	if g := st.Gossip; g != nil {
		fmt.Fprintf(w, "gossip: %d rounds, %d suspected, %d declared dead, %d refuted\n", g.Rounds, g.Suspected, g.Declared, g.Refuted)
	}
	if rb := st.Rebalance; rb != nil {
		fmt.Fprintf(w, "rebalance: %d changes, %d tiles moved, %d records sent, %d dropped\n", rb.Changes, rb.MovedTiles, rb.Sent, rb.Dropped)
	}
}

func byTarget(m map[string]int) string {
	if len(m) == 0 {
		return ""
	}
	ids := make([]string, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	parts := make([]string, len(ids))
	for i, id := range ids {
		parts[i] = fmt.Sprintf("%s %d", id, m[id])
	}
	return " (for " + strings.Join(parts, ", ") + ")"
}

// clusterView is what one frame of quakectl top shows.
type clusterView struct {
	At          time.Time
	RingFrom    string // node whose ring the ownership panel shows
	RingVersion uint64
	Config      string // "N=3 W=2 R=2"
	Ownership   map[string]api.TileShare
	Nodes       []nodeView // sorted by id
	Pairs       []pairRoot // every pair of nodes, sorted
}

// nodeView is one row of the node table.
type nodeView struct {
	ID  string
	URL string
	Err string // set when the node did not answer GET /cluster/status
	// State is the gossip state most answering nodes give this node
	// (ties go to the worse state); "down" if it did not answer and no
	// one reported on it.
	State  string
	Events int
	// Lag is the writes this node has not acknowledged yet: hints for it
	// that the answering nodes still hold.
	Lag int
}

// pairRoot is the Merkle-root comparison of two co-replicas.
type pairRoot struct {
	A, B         string
	RootA, RootB uint64
	Err          string // a side did not answer
}

func (p pairRoot) agree() bool { return p.Err == "" && p.RootA == p.RootB }

// summarize builds a frame from the status each node returned (missing
// from statuses if it failed with errs[id]) and the pair roots.
func summarize(at time.Time, peers map[string]string, statuses map[string]api.Status, errs map[string]error, pairs []pairRoot) clusterView {
	ids := make([]string, 0, len(peers))
	for id := range peers {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	v := clusterView{At: at, Pairs: pairs}
	for _, id := range ids {
		if st, ok := statuses[id]; ok && v.Ownership == nil {
			v.RingFrom, v.RingVersion, v.Ownership = id, st.RingVersion, st.Ownership
			v.Config = fmt.Sprintf("N=%d W=%d R=%d", st.Config.N, st.Config.W, st.Config.R)
		}
	}
	rank := map[string]int{"alive": 0, "suspect": 1, "dead": 2}
	for _, id := range ids {
		nv := nodeView{ID: id, URL: peers[id]}
		votes := map[string]int{}
		for _, st := range statuses {
			for _, m := range st.Membership {
				if m.ID == id {
					votes[m.State.String()]++
				}
			}
			if st.Hints != nil {
				nv.Lag += st.Hints.ByTarget[id]
			}
		}
		best := ""
		for s, n := range votes {
			if best == "" || n > votes[best] || (n == votes[best] && rank[s] > rank[best]) {
				best = s
			}
		}
		st, ok := statuses[id]
		switch {
		case ok:
			nv.Events = st.Store.Events
			if best == "" {
				best = "alive" // gossip off: it answered
			}
		default:
			if err := errs[id]; err != nil {
				nv.Err = err.Error()
			} else {
				nv.Err = "no reply"
			}
			if best == "" {
				best = "down"
			}
		}
		nv.State = best
		v.Nodes = append(v.Nodes, nv)
	}
	return v
}

// collect asks every node for its status and every pair of answering
// nodes for their Merkle roots over the tiles they share.
func collect(ctx context.Context, c *api.Client, peers map[string]string, at time.Time) clusterView {
	var mu sync.Mutex
	var wg sync.WaitGroup
	statuses := map[string]api.Status{}
	errs := map[string]error{}
	for id, u := range peers {
		wg.Add(1)
		go func(id, u string) {
			defer wg.Done()
			st, err := c.Status(ctx, u)
			mu.Lock()
			defer mu.Unlock()
			if ue := (*url.Error)(nil); errors.As(err, &ue) {
				err = ue.Err // the reason, without the repeated URL
			}
			if err != nil {
				errs[id] = err
			} else {
				statuses[id] = st
			}
		}(id, u)
	}
	wg.Wait()

	ids := make([]string, 0, len(peers))
	for id := range peers {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	var pairs []pairRoot
	for i := range ids {
		for j := i + 1; j < len(ids); j++ {
			pairs = append(pairs, pairRoot{A: ids[i], B: ids[j]})
		}
	}
	for k := range pairs {
		p := &pairs[k]
		_, okA := statuses[p.A]
		_, okB := statuses[p.B]
		if !okA || !okB {
			p.Err = "node down"
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			a, errA := c.Root(ctx, p.A, p.B)
			b, errB := c.Root(ctx, p.B, p.A)
			switch {
			case errA != nil:
				p.Err = errA.Error()
			case errB != nil:
				p.Err = errB.Error()
			default:
				p.RootA, p.RootB = a.Root, b.Root
			}
		}()
	}
	wg.Wait()
	return summarize(at, peers, statuses, errs, pairs)
}

// barWidth is the width of the longest ownership bar.
const barWidth = 30

// renderTop writes one frame: the ring ownership panel, the node table and
// the Merkle-root footer.
func renderTop(w io.Writer, v clusterView) {
	fmt.Fprintf(w, "quake-mesh top  %s", v.At.UTC().Format("2006-01-02 15:04:05Z"))
	if v.Ownership != nil {
		fmt.Fprintf(w, "  ring v%d (from %s)  %s", v.RingVersion, v.RingFrom, v.Config)
	}
	fmt.Fprintln(w)

	fmt.Fprintf(w, "\nRING OWNERSHIP  primary tiles of %s; owned = tiles held as one of N replicas\n", commas(totalTiles))
	if v.Ownership == nil {
		fmt.Fprintln(w, "  no node answered")
	} else {
		members := make([]string, 0, len(v.Ownership))
		max := 0
		for m, s := range v.Ownership {
			members = append(members, m)
			if s.Primary > max {
				max = s.Primary
			}
		}
		sort.Strings(members)
		for _, m := range members {
			s := v.Ownership[m]
			n := 0
			if max > 0 {
				n = (s.Primary*barWidth + max/2) / max
			}
			fmt.Fprintf(w, "  %-4s %s%s %7s %5s%%   owned %7s\n", m, strings.Repeat("█", n), strings.Repeat("░", barWidth-n),
				commas(s.Primary), pct(s.Primary, totalTiles), commas(s.Owned))
		}
	}

	fmt.Fprintln(w, "\nNODES")
	fmt.Fprintf(w, "  %-4s %-8s %8s %5s  %s\n", "node", "state", "events", "lag", "address")
	for _, n := range v.Nodes {
		events, lag, addr := commas(n.Events), fmt.Sprint(n.Lag), n.URL
		if n.Err != "" {
			events, addr = "-", n.URL+"  ("+shorten(n.Err, 64)+")"
		}
		fmt.Fprintf(w, "  %-4s %-8s %8s %5s  %s\n", n.ID, n.State, events, lag, addr)
	}

	agree, known := 0, 0
	var differ, unknown []string
	for _, p := range v.Pairs {
		name := p.A + "-" + p.B
		switch {
		case p.Err != "":
			unknown = append(unknown, name)
		case p.agree():
			agree++
			known++
		default:
			differ = append(differ, name)
			known++
		}
	}
	fmt.Fprintf(w, "\nMERKLE  %d/%d pairs agree", agree, len(v.Pairs))
	if len(differ) > 0 {
		fmt.Fprintf(w, "; differ: %s", strings.Join(differ, " "))
	}
	if len(unknown) > 0 {
		fmt.Fprintf(w, "; no answer: %s", strings.Join(unknown, " "))
	}
	fmt.Fprintln(w)
	fmt.Fprintln(w, "lag = writes acknowledged by the cluster that the node has not received (hints other nodes hold for it)")
}

func shorten(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n-3] + "..."
}

// commas formats n with thousands separators.
func commas(n int) string {
	s := fmt.Sprint(n)
	neg := strings.HasPrefix(s, "-")
	if neg {
		s = s[1:]
	}
	var b strings.Builder
	for i, c := range s {
		if i > 0 && (len(s)-i)%3 == 0 {
			b.WriteByte(',')
		}
		b.WriteRune(c)
	}
	if neg {
		return "-" + b.String()
	}
	return b.String()
}

// topCmd redraws the cluster view every -every until interrupted, or for
// -n frames.
func topCmd(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("top", flag.ContinueOnError)
	fs.SetOutput(out)
	peers := fs.String("peers", defaultPeers, "comma-separated id=base-URL list of the nodes to watch")
	every := fs.Duration("every", time.Second, "refresh interval")
	frames := fs.Int("n", 0, "frames to draw, then exit (0: until interrupted); -n 1 prints once without clearing the screen")
	timeout := fs.Duration("timeout", 2*time.Second, "per-request timeout")
	if err := fs.Parse(args); err != nil {
		return err
	}
	pm, err := parsePeers(*peers)
	if err != nil {
		return err
	}
	if len(pm) == 0 {
		return fmt.Errorf("-peers is empty")
	}
	c := api.NewClient(&http.Client{Timeout: *timeout}, pm)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	tick := time.NewTicker(*every)
	defer tick.Stop()
	for i := 0; *frames == 0 || i < *frames; i++ {
		// The client's Timeout bounds each request; a frame-wide deadline
		// would make the Merkle-root calls, which run after the status
		// calls and two per pair in sequence, share one -timeout.
		v := collect(ctx, c, pm, time.Now())
		if ctx.Err() != nil {
			return nil
		}
		var b strings.Builder
		if *frames != 1 {
			b.WriteString("\x1b[H\x1b[2J") // home and clear
		}
		renderTop(&b, v)
		if _, err := io.WriteString(out, b.String()); err != nil {
			return err
		}
		if *frames != 0 && i == *frames-1 {
			break
		}
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
	}
	return nil
}
