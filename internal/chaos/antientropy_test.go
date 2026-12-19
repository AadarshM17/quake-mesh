package chaos

import (
	"context"
	"errors"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/AadarshM17/quake-mesh/internal/antientropy"
	"github.com/AadarshM17/quake-mesh/internal/cluster"
	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/replay"
	"github.com/AadarshM17/quake-mesh/internal/replicate"
)

// crashN3 writes the 1,000-event extract with n3 crashed for writes 200 to
// 799, hinted handoff and read repair off, so only anti-entropy can heal n3.
func crashN3(t *testing.T) (*cluster.Local, []ingest.Event, []string) {
	t.Helper()
	evs, _, err := replay.Load(fixture)
	if err != nil {
		t.Fatal(err)
	}
	var net *Net
	cl, err := cluster.Start(cluster.Options{Nodes: 5, Config: replicate.DefaultConfig,
		HandoffInterval: -1, NoReadRepair: true,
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
	}
	// Let the background third put of the last writes land.
	time.Sleep(100 * time.Millisecond)
	gap := missing(cl, "n3", evs)
	if len(gap) == 0 {
		t.Fatal("crash had no effect on n3")
	}
	for _, n := range []string{"n1", "n2", "n4", "n5"} {
		if g := missing(cl, n, evs); len(g) != 0 {
			t.Fatalf("setup: %s also missing %d writes", n, len(g))
		}
	}
	return cl, evs, gap
}

// One anti-entropy round from n3 over HTTP must pull exactly the records n3
// missed, push nothing, and leave every pair of co-replicas with equal roots.
func TestAntiEntropyHealsCrashedReplicaOverHTTP(t *testing.T) {
	cl, evs, gap := crashN3(t)
	ctx := context.Background()
	n3 := cl.Node("n3")

	start := time.Now()
	results, err := n3.AE.SyncAll(ctx, cl.Client)
	took := time.Since(start)
	if err != nil {
		t.Fatal(err)
	}
	var pulled, pushed []string
	trips, tiles := 0, 0
	for _, r := range results {
		pulled = append(pulled, r.Pulled...)
		pushed = append(pushed, r.Pushed...)
		trips += r.RoundTrips
		tiles += r.Tiles
	}
	sort.Strings(pulled)
	sort.Strings(gap)
	if !reflect.DeepEqual(pulled, gap) || len(pushed) != 0 {
		t.Fatalf("pulled %d records (pushed %d), want exactly the %d n3 missed", len(pulled), len(pushed), len(gap))
	}
	if g := missing(cl, "n3", evs); len(g) != 0 {
		t.Fatalf("n3 still missing %d", len(g))
	}
	t.Logf("n3 down for writes 200-799: missing %d; one anti-entropy round with %d co-replicas took %s, "+
		"%d tree/digest requests, %d differing tiles, pulled %d records, pushed %d",
		len(gap), len(results), took.Round(time.Millisecond), trips, tiles, len(pulled), len(pushed))

	st, err := cl.Client.Status(ctx, n3.URL)
	if err != nil || st.AntiEntropy == nil || st.AntiEntropy.Pulled != len(gap) || st.AntiEntropy.Pushed != 0 || st.AntiEntropy.Failed != 0 {
		t.Fatalf("status %+v %v", st.AntiEntropy, err)
	}

	// Every co-replica pair now has the same root, so a full round from
	// every node sends one request per pair and moves nothing.
	for _, n := range cl.Nodes {
		rs, err := n.AE.SyncAll(ctx, cl.Client)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range rs {
			if !r.Equal || r.RoundTrips != 1 {
				t.Fatalf("%s vs %s after heal: %+v", n.ID, r.Peer, r)
			}
		}
	}
}

// With the periodic loop on every node, n3 catches up on its own.
func TestAntiEntropyLoopConverges(t *testing.T) {
	cl, evs, gap := crashN3(t)
	start := time.Now()
	cl.StartAntiEntropy(50 * time.Millisecond)
	deadline := time.Now().Add(10 * time.Second)
	for len(missing(cl, "n3", evs)) != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("n3 still missing %d of %d after 10s", len(missing(cl, "n3", evs)), len(gap))
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Logf("n3 missing %d; with anti-entropy every 50 ms on all nodes it held them all after %s",
		len(gap), time.Since(start).Round(time.Millisecond))
}

// With WrapAntiEntropy, a partition also cuts Merkle syncs: n3 cannot pull
// from the far side, and it pulls exactly what it missed once healed.
func TestAntiEntropyRespectsPartition(t *testing.T) {
	evs, _, err := replay.Load(fixture)
	if err != nil {
		t.Fatal(err)
	}
	evs = evs[:200]
	var net *Net
	get := func() *Net {
		if net == nil {
			net = New(nil, Options{Seed: 3})
		}
		return net
	}
	cl, err := cluster.Start(cluster.Options{Nodes: 5, Config: replicate.DefaultConfig,
		HandoffInterval: -1, NoReadRepair: true,
		WrapTransport: func(self string, tr replicate.Transport) replicate.Transport {
			get().inner = tr
			return net.Transport(self)
		},
		WrapAntiEntropy: func(self string, p antientropy.Peer) antientropy.Peer { return get().AntiEntropy(self, p) },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx := context.Background()
	net.Crash("n3")
	for _, ev := range evs {
		if _, err := cl.Client.WriteEvent(ctx, cl.Node("n1").URL, ev); err != nil {
			t.Fatal(err)
		}
	}
	cl.Gate.Wait()
	net.Restart("n3")
	gap := missing(cl, "n3", evs)
	if len(gap) == 0 {
		t.Fatal("n3 missed nothing")
	}
	n3 := cl.Node("n3")
	net.Partition([]string{"n3"}, []string{"n1", "n2", "n4", "n5"})
	if _, err := n3.AE.SyncAll(ctx, n3.AEPeer); !errors.Is(err, ErrPartitioned) {
		t.Fatalf("sync across the partition: %v", err)
	}
	if g := missing(cl, "n3", evs); len(g) != len(gap) {
		t.Fatalf("n3 pulled through a partition: missing %d, was %d", len(g), len(gap))
	}
	if net.Counts()[Partitioned] == 0 {
		t.Fatal("no merkle request was refused")
	}
	net.Heal()
	if _, err := n3.AE.SyncAll(ctx, n3.AEPeer); err != nil {
		t.Fatal(err)
	}
	if g := missing(cl, "n3", evs); len(g) != 0 {
		t.Fatalf("after heal n3 still missing %d", len(g))
	}
	roots := 0
	for _, e := range net.Log() {
		if e.Op == "merkle-root" {
			roots++
		}
	}
	if roots < 8 {
		t.Fatalf("logged %d merkle-root requests, want one per peer per sync", roots)
	}
}
