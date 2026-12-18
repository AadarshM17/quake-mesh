package chaos

import (
	"context"
	"testing"

	"github.com/AadarshM17/quake-mesh/internal/cluster"
	"github.com/AadarshM17/quake-mesh/internal/replay"
	"github.com/AadarshM17/quake-mesh/internal/replicate"
)

const fixture = "../../testdata/usgs_2024-01_m2.5_first1000.geojson"

// A 2/3 split of a five-node HTTP cluster, writing the real extract through
// a node on each side. A W=2 write succeeds exactly when at least two of the
// tile's three owners are on the coordinator's side. On the two-node minority
// that means only tiles both minority nodes own; most writes fail there.
func TestPartitionMinorityLosesWriteQuorum(t *testing.T) {
	evs, _, err := replay.Load(fixture)
	if err != nil {
		t.Fatal(err)
	}
	var net *Net
	cl, err := cluster.Start(cluster.Options{Nodes: 5, Config: replicate.DefaultConfig,
		WrapTransport: func(self string, tr replicate.Transport) replicate.Transport {
			if net == nil {
				net = New(tr, Options{Seed: 1})
			}
			return net.Transport(self)
		}})
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()

	minority, majority := []string{"n1", "n2"}, []string{"n3", "n4", "n5"}
	net.Partition(minority, majority)
	ctx := context.Background()
	side := func(nodes []string) map[string]bool {
		m := map[string]bool{}
		for _, n := range nodes {
			m[n] = true
		}
		return m
	}
	for _, tc := range []struct {
		name  string
		coord string
		side  map[string]bool
	}{{"minority", "n1", side(minority)}, {"majority", "n3", side(majority)}} {
		ok, failed := 0, 0
		for _, ev := range evs {
			reachable := 0
			for _, o := range cl.Ring.Owners(string(ev.Tile), 3) {
				if tc.side[o] {
					reachable++
				}
			}
			_, err := cl.Client.WriteEvent(ctx, cl.Node(tc.coord).URL, ev)
			if (err == nil) != (reachable >= 2) {
				t.Fatalf("%s write %s with %d reachable owners: err = %v", tc.name, ev.ID, reachable, err)
			}
			if err == nil {
				ok++
			} else {
				failed++
			}
		}
		t.Logf("%s side via %s: %d of %d writes acknowledged, %d failed", tc.name, tc.coord, ok, len(evs), failed)
		if tc.name == "minority" && failed <= ok {
			t.Fatalf("minority acknowledged %d and failed %d", ok, failed)
		}
		if tc.name == "majority" && ok <= failed {
			t.Fatalf("majority acknowledged %d and failed %d", ok, failed)
		}
	}

	// A single isolated node cannot reach W=2 for any tile.
	net.Partition([]string{"n1"}, []string{"n2", "n3", "n4", "n5"})
	for _, ev := range evs[:100] {
		if _, err := cl.Client.WriteEvent(ctx, cl.Node("n1").URL, ev); err == nil {
			t.Fatalf("isolated n1 acknowledged %s", ev.ID)
		}
	}

	// After healing, every write from the former minority succeeds.
	net.Heal()
	for _, ev := range evs {
		if _, err := cl.Client.WriteEvent(ctx, cl.Node("n1").URL, ev); err != nil {
			t.Fatalf("after heal: %v", err)
		}
	}
	c := net.Counts()
	t.Logf("fault log: %d partitioned, %d delivered", c[Partitioned], c[Deliver])
}
