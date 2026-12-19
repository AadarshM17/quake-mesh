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

// repairTotals sums the read-repair section of /cluster/status.
func repairTotals(t *testing.T, cl *cluster.Local) replicate.RepairStats {
	t.Helper()
	var sum replicate.RepairStats
	for _, n := range cl.Nodes {
		st, err := cl.Client.Status(context.Background(), n.URL)
		if err != nil {
			t.Fatal(err)
		}
		if st.ReadRepair == nil {
			t.Fatalf("%s status has no readRepair section", n.ID)
		}
		sum.Reads += st.ReadRepair.Reads
		sum.Repaired += st.ReadRepair.Repaired
		sum.Failed += st.ReadRepair.Failed
	}
	return sum
}

// n3 crashes for the middle 600 of 1,000 real USGS writes, with hinted
// handoff switched off so nothing else heals it. After n3 restarts, one
// quorum read of every acknowledged event, rotating over all five nodes,
// must leave n3 holding everything it owns, and the repair writes must be
// counted in /cluster/status.
func TestReadRepairHealsCrashedReplica(t *testing.T) {
	evs, _, err := replay.Load(fixture)
	if err != nil {
		t.Fatal(err)
	}
	var net *Net
	cl, err := cluster.Start(cluster.Options{Nodes: 5, Config: replicate.DefaultConfig,
		HandoffInterval: -1,
		WrapTransport: func(self string, tr replicate.Transport) replicate.Transport {
			if net == nil {
				net = New(tr, Options{Seed: 7})
			}
			return net.Transport(self)
		}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	ctx := context.Background()

	live := []string{"n1", "n2", "n4", "n5"}
	var acked []ingest.Event
	for i, ev := range evs {
		coord := nodes[i%len(nodes)]
		switch {
		case i == 200:
			net.Crash("n3")
		case i == 800:
			net.Restart("n3")
		}
		if i >= 200 && i < 800 {
			coord = live[i%len(live)]
		}
		if _, err := cl.Client.WriteEvent(ctx, cl.Node(coord).URL, ev); err != nil {
			t.Fatalf("write %d (%s): %v", i, ev.ID, err)
		}
		acked = append(acked, ev)
	}
	// Let the background third put of the last writes land.
	time.Sleep(100 * time.Millisecond)
	before := missing(cl, "n3", acked)
	if len(before) == 0 {
		t.Fatal("crash had no effect on n3")
	}
	if r := repairTotals(t, cl); r != (replicate.RepairStats{}) {
		t.Fatalf("repairs before any read: %+v", r)
	}

	start := time.Now()
	for i, ev := range acked {
		rr, err := cl.Client.ReadEvent(ctx, cl.Node(nodes[i%len(nodes)]).URL, ev.Tile, ev.ID)
		if err != nil || !rr.Found || rr.Record.Event.Updated != ev.Updated {
			t.Fatalf("read %s: %+v %v", ev.ID, rr, err)
		}
	}
	reads := time.Since(start)
	for _, n := range cl.Nodes {
		n.Coord.Repair.Wait()
	}

	for _, n := range cl.Nodes {
		if gap := missing(cl, n.ID, acked); len(gap) != 0 {
			t.Fatalf("%s still lacks %d acknowledged writes after one read each, e.g. %s", n.ID, len(gap), gap[0])
		}
	}
	r := repairTotals(t, cl)
	t.Logf("n3 down for writes 200-799 with handoff off: missing %d of the writes it owns; "+
		"one quorum read of each of %d events (%s) made %d repair writes in %d reads, %d failed; n3 now missing 0",
		len(before), len(acked), reads.Round(time.Millisecond), r.Repaired, r.Reads, r.Failed)
	if r.Repaired != len(before) || r.Reads != len(before) || r.Failed != 0 {
		t.Fatalf("repair totals %+v, want %d repairs", r, len(before))
	}

	// A second pass finds every replica current and repairs nothing.
	for i, ev := range acked {
		if _, err := cl.Client.ReadEvent(ctx, cl.Node(nodes[i%len(nodes)]).URL, ev.Tile, ev.ID); err != nil {
			t.Fatal(err)
		}
	}
	for _, n := range cl.Nodes {
		n.Coord.Repair.Wait()
	}
	if r2 := repairTotals(t, cl); r2 != r {
		t.Fatalf("second pass repaired again: %+v then %+v", r, r2)
	}
}
