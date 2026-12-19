package cluster

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/AadarshM17/quake-mesh/internal/gossip"
	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/replicate"
)

func TestStartRejectsBadOptions(t *testing.T) {
	if _, err := Start(Options{Nodes: 0, Config: replicate.DefaultConfig}); err == nil {
		t.Fatal("expected error for zero nodes")
	}
	if _, err := Start(Options{Nodes: 3, Config: replicate.Config{N: 3, W: 5, R: 1}}); err == nil {
		t.Fatal("expected error for W > N")
	}
}

func TestStartServesStatus(t *testing.T) {
	cl, err := Start(Options{Nodes: 3, Config: replicate.DefaultConfig})
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if cl.Node("n2") == nil || cl.Node("n9") != nil {
		t.Fatal("Node lookup")
	}
	st, err := cl.Client.Status(context.Background(), cl.Node("n2").URL)
	if err != nil {
		t.Fatal(err)
	}
	if st.Node != "n2" || len(st.Members) != 3 || st.Config.N != 3 {
		t.Fatalf("status %+v", st)
	}
	if st.Hints == nil || st.Hints.Max != replicate.DefaultMaxHints || st.Hints.Pending != 0 {
		t.Fatalf("hint status %+v", st.Hints)
	}
	if st.ReadRepair == nil || *st.ReadRepair != (replicate.RepairStats{}) {
		t.Fatalf("read repair status %+v", st.ReadRepair)
	}
	off, err := Start(Options{Nodes: 3, Config: replicate.DefaultConfig, NoReadRepair: true})
	if err != nil {
		t.Fatal(err)
	}
	defer off.Close()
	if st, err := off.Client.Status(context.Background(), off.Node("n1").URL); err != nil || st.ReadRepair != nil {
		t.Fatalf("read repair off: status %+v err %v", st, err)
	}
}

func benchEvent(i int) ingest.Event {
	m := 3.0
	lat, lon := float64(i%170-85), float64(i%350-175)
	return ingest.Event{ID: fmt.Sprintf("bench%d", i), Updated: int64(i), Mag: &m,
		Lat: lat, Lon: lon, Tile: ingest.TileOf(lat, lon)}
}

// BenchmarkQuorumWrite measures one HTTP quorum write (N=3, W=2) on a local
// five-node cluster. Events are synthetic; the replay benchmark in
// `quakectl bench` uses the real extract.
func BenchmarkQuorumWrite(b *testing.B) {
	cl, err := Start(Options{Nodes: 5, Config: replicate.DefaultConfig})
	if err != nil {
		b.Fatal(err)
	}
	defer cl.Close()
	ctx := context.Background()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := cl.Client.WriteEvent(ctx, cl.Nodes[i%5].URL, benchEvent(i)); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkQuorumRead measures one HTTP quorum read (N=3, R=2).
func BenchmarkQuorumRead(b *testing.B) {
	cl, err := Start(Options{Nodes: 5, Config: replicate.DefaultConfig})
	if err != nil {
		b.Fatal(err)
	}
	defer cl.Close()
	ctx := context.Background()
	evs := make([]ingest.Event, 26)
	for i := range evs {
		evs[i] = benchEvent(i)
		if _, err := cl.Client.WriteEvent(ctx, cl.Nodes[0].URL, evs[i]); err != nil {
			b.Fatal(err)
		}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ev := evs[i%len(evs)]
		if _, err := cl.Client.ReadEvent(ctx, cl.Nodes[i%5].URL, ev.Tile, ev.ID); err != nil {
			b.Fatal(err)
		}
	}
}

// With StartGossip on wall-clock timers and no faults, every node keeps
// every member alive at incarnation 0 and its rounds advance.
func TestStartGossipKeepsHealthyClusterAlive(t *testing.T) {
	cl, err := Start(Options{Nodes: 4, Config: replicate.DefaultConfig})
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	cl.StartGossip(5 * time.Millisecond)
	deadline := time.Now().Add(5 * time.Second)
	for cl.Node("n4").Gossip.Round() < 20 {
		if time.Now().After(deadline) {
			t.Fatal("gossip rounds did not advance")
		}
		time.Sleep(5 * time.Millisecond)
	}
	for _, n := range cl.Nodes {
		for _, m := range n.Gossip.Members() {
			if m.State != gossip.Alive || m.Incarnation != 0 {
				t.Fatalf("%s sees %+v", n.ID, m)
			}
		}
		if st := n.Gossip.Stats(); st.Acks != st.Pings {
			t.Fatalf("%s: %+v", n.ID, st)
		}
	}
}

func TestAddNodeJoinsRingThroughGossip(t *testing.T) {
	cl, err := Start(Options{Nodes: 3, Config: replicate.DefaultConfig})
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx := context.Background()
	for i := 0; i < 200; i++ {
		if _, err := cl.Client.WriteEvent(ctx, cl.Node("n1").URL, benchEvent(i)); err != nil {
			t.Fatal(err)
		}
	}
	n4, err := cl.AddNode()
	if err != nil || n4.ID != "n4" {
		t.Fatalf("AddNode: %v %v", n4, err)
	}
	if _, err := cl.Rebalance(ctx, "n9"); err == nil {
		t.Fatal("unknown viewer accepted")
	}
	// Before gossip spreads n4, n1's view does not have it: nothing moves.
	if rep, err := cl.Rebalance(ctx, "n1"); err != nil || rep.MovedTiles != 0 {
		t.Fatalf("early rebalance %+v %v", rep, err)
	}
	for r := 0; r < 20; r++ {
		for _, n := range cl.Nodes {
			n.Gossip.Tick(ctx)
		}
	}
	rep, err := cl.Rebalance(ctx, "n1")
	if err != nil || fmt.Sprint(rep.Added) != "[n4]" || rep.MovedTiles == 0 {
		t.Fatalf("rebalance %+v %v", rep, err)
	}
	cl.Gate.Wait()
	if n4.Store.Stats().Events == 0 {
		t.Fatal("n4 received no records")
	}
	for i := 0; i < 200; i++ {
		ev := benchEvent(i)
		copies := 0
		for _, n := range cl.Nodes {
			if _, ok := n.Store.Get(ev.ID); ok {
				copies++
			}
		}
		if copies != 3 {
			t.Fatalf("%s has %d copies", ev.ID, copies)
		}
	}
	st, err := cl.Client.Status(ctx, n4.URL)
	if err != nil {
		t.Fatal(err)
	}
	if len(st.Members) != 4 || st.Rebalance == nil || st.Rebalance.Changes != 1 || st.Rebalance.MovedTiles != rep.MovedTiles {
		t.Fatalf("status %+v rebalance %+v", st.Members, st.Rebalance)
	}
}
