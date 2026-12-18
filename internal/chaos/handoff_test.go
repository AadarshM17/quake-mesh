package chaos

import (
	"context"
	"testing"
	"time"

	"github.com/AadarshM17/quake-mesh/internal/cluster"
	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/replay"
	"github.com/AadarshM17/quake-mesh/internal/replicate"
)

func startChaosCluster(t *testing.T, opts Options, maxHints int) (*cluster.Local, *Net) {
	t.Helper()
	var net *Net
	cl, err := cluster.Start(cluster.Options{Nodes: 5, Config: replicate.DefaultConfig,
		MaxHints: maxHints, HandoffInterval: 20 * time.Millisecond,
		WrapTransport: func(self string, tr replicate.Transport) replicate.Transport {
			if net == nil {
				net = New(tr, opts)
			}
			return net.Transport(self)
		}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return cl, net
}

// hintTotals sums the hint section of /cluster/status over all nodes.
func hintTotals(t *testing.T, cl *cluster.Local) replicate.HintStats {
	t.Helper()
	var sum replicate.HintStats
	for _, n := range cl.Nodes {
		st, err := cl.Client.Status(context.Background(), n.URL)
		if err != nil {
			t.Fatal(err)
		}
		if st.Hints == nil {
			t.Fatalf("%s status has no hints section", n.ID)
		}
		sum.Pending += st.Hints.Pending
		sum.Stored += st.Hints.Stored
		sum.Delivered += st.Hints.Delivered
		sum.Dropped += st.Hints.Dropped
		sum.Max += st.Hints.Max
	}
	return sum
}

// missing lists acknowledged writes that node owns but does not hold at the
// acknowledged version or newer.
func missing(cl *cluster.Local, node string, acked []ingest.Event) []string {
	var out []string
	for _, ev := range acked {
		owns := false
		for _, o := range cl.Ring.Owners(string(ev.Tile), 3) {
			owns = owns || o == node
		}
		if !owns {
			continue
		}
		r, ok := cl.Node(node).Store.Get(ev.ID)
		if !ok || r.Event.Updated < ev.Updated {
			out = append(out, ev.ID)
		}
	}
	return out
}

// One replica (n3) crashes for the middle 600 of 1,000 real USGS writes while
// 5% of all replica messages are also dropped. Coordinators rotate over the
// live nodes. After n3 restarts, hinted handoff alone (no read repair or
// anti-entropy exists yet) must leave every owner, n3 included, holding every
// acknowledged write.
func TestHintedHandoffRecoversCrashedReplica(t *testing.T) {
	evs, _, err := replay.Load(fixture)
	if err != nil {
		t.Fatal(err)
	}
	cl, net := startChaosCluster(t, Options{Seed: 7, Drop: 0.05}, 0)
	ctx := context.Background()
	live := []string{"n1", "n2", "n4", "n5"}
	var acked []ingest.Event
	failed := 0
	for i, ev := range evs {
		switch i {
		case 200:
			net.Crash("n3")
		case 800:
			// n3 is still down here; record what it missed before it returns.
			gap := missing(cl, "n3", acked)
			pending := hintTotals(t, cl).Pending
			t.Logf("n3 down for writes 200-799: missing %d acknowledged writes it owns, %d hints pending cluster-wide",
				len(gap), pending)
			if len(gap) == 0 {
				t.Fatal("crash had no effect on n3")
			}
			net.Restart("n3")
		}
		coord := live[i%len(live)]
		if i < 200 || i >= 800 {
			coord = nodes[i%len(nodes)]
		}
		if _, err := cl.Client.WriteEvent(ctx, cl.Node(coord).URL, ev); err != nil {
			failed++
			continue
		}
		acked = append(acked, ev)
	}

	start := time.Now()
	deadline := start.Add(10 * time.Second)
	for hintTotals(t, cl).Pending != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("hints still pending after 10s: %+v", hintTotals(t, cl))
		}
		time.Sleep(10 * time.Millisecond)
	}
	drain := time.Since(start)

	for _, n := range cl.Nodes {
		if gap := missing(cl, n.ID, acked); len(gap) != 0 {
			t.Fatalf("%s lacks %d acknowledged writes after handoff, e.g. %s", n.ID, len(gap), gap[0])
		}
	}
	h := hintTotals(t, cl)
	c := net.Counts()
	t.Logf("%d of %d writes acknowledged, %d failed; hints stored %d, delivered %d, dropped %d; "+
		"pending reached 0 %s after the last write; messages: %d crashed, %d dropped",
		len(acked), len(evs), failed, h.Stored, h.Delivered, h.Dropped, drain.Round(time.Millisecond),
		c[Crashed], c[Drop])
	if h.Delivered == 0 || h.Dropped != 0 {
		t.Fatalf("hint totals %+v", h)
	}
}

// With a small bound, a long outage overflows the queue: the overflow is
// refused and counted in /cluster/status, and pending never passes the bound.
func TestHintQueueIsBoundedAndCounted(t *testing.T) {
	evs, _, err := replay.Load(fixture)
	if err != nil {
		t.Fatal(err)
	}
	const bound = 25
	cl, net := startChaosCluster(t, Options{Seed: 1}, bound)
	net.Crash("n3")
	ctx := context.Background()
	for i, ev := range evs {
		coord := []string{"n1", "n2", "n4", "n5"}[i%4]
		if _, err := cl.Client.WriteEvent(ctx, cl.Node(coord).URL, ev); err != nil {
			t.Fatalf("write %s with only n3 down: %v", ev.ID, err)
		}
	}
	// Writes return after W=2; the third put, and its hint, can land later.
	time.Sleep(100 * time.Millisecond)
	for _, n := range cl.Nodes {
		st, err := cl.Client.Status(ctx, n.URL)
		if err != nil {
			t.Fatal(err)
		}
		if st.Hints.Pending > bound || st.Hints.Max != bound {
			t.Fatalf("%s hints %+v", n.ID, st.Hints)
		}
	}
	h := hintTotals(t, cl)
	t.Logf("n3 down for all %d writes, bound %d per node: %d hints pending, %d dropped", len(evs), bound, h.Pending, h.Dropped)
	if h.Dropped == 0 {
		t.Fatal("no hints dropped at a bound this small")
	}
	if h.Pending != h.Stored || h.Delivered != 0 {
		t.Fatalf("with n3 still down every kept hint should be pending: %+v", h)
	}
}
