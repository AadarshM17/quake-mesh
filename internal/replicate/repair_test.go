package replicate

import (
	"context"
	"testing"

	"github.com/AadarshM17/quake-mesh/internal/ingest"
)

func newRepairCluster() *cluster {
	c := newCluster(DefaultConfig, "n1", "n2", "n3", "n4", "n5")
	for _, co := range c.coords {
		co.Repair = NewReadRepair()
	}
	return c
}

// One owner misses the newer write. A single quorum read through another
// owner must bring it up to date and count exactly one repair write.
func TestReadRepairUpdatesStaleReplica(t *testing.T) {
	c := newRepairCluster()
	tile := ingest.Tile("37_137")
	owners := c.ring.Owners(string(tile), 3)
	ctx := context.Background()
	if _, err := c.coords[owners[0]].Write(ctx, rec("us1", tile, 1)); err != nil {
		t.Fatal(err)
	}
	waitAll(t, c, tile, "us1", 1)
	c.net.setDown(true, owners[2])
	if _, err := c.coords[owners[0]].Write(ctx, rec("us1", tile, 2)); err != nil {
		t.Fatal(err)
	}
	waitRefused(t, c, owners[2], 1)
	c.net.setDown(false, owners[2])
	if r, _ := c.net.stores[owners[2]].Get("us1"); r.Event.Updated != 1 {
		t.Fatalf("setup: %s holds v%d, want stale v1", owners[2], r.Event.Updated)
	}

	coord := c.coords[owners[1]]
	res, err := coord.Read(ctx, tile, "us1")
	if err != nil || res.Record.Event.Updated != 2 {
		t.Fatalf("read res=%+v err=%v", res, err)
	}
	coord.Repair.Wait()
	if r, _ := c.net.stores[owners[2]].Get("us1"); r.Event.Updated != 2 {
		t.Fatalf("after one read %s holds v%d, want v2", owners[2], r.Event.Updated)
	}
	if st := coord.Repair.Stats(); st != (RepairStats{Reads: 1, Repaired: 1}) {
		t.Fatalf("stats %+v", st)
	}

	// Now every owner is current: another read repairs nothing.
	if _, err := coord.Read(ctx, tile, "us1"); err != nil {
		t.Fatal(err)
	}
	coord.Repair.Wait()
	if st := coord.Repair.Stats(); st != (RepairStats{Reads: 1, Repaired: 1}) {
		t.Fatalf("read of a converged key repaired: %+v", st)
	}
}

// An owner with no copy at all is filled in, including when the coordinator
// itself is that owner.
func TestReadRepairFillsMissingCopy(t *testing.T) {
	c := newRepairCluster()
	tile := ingest.Tile("12_34")
	owners := c.ring.Owners(string(tile), 3)
	ctx := context.Background()
	c.net.setDown(true, owners[0])
	if _, err := c.coords[owners[1]].Write(ctx, rec("ak9", tile, 5)); err != nil {
		t.Fatal(err)
	}
	waitRefused(t, c, owners[0], 1)
	c.net.setDown(false, owners[0])
	if _, ok := c.net.stores[owners[0]].Get("ak9"); ok {
		t.Fatal("setup: down owner got the write")
	}
	coord := c.coords[owners[0]]
	res, err := coord.Read(ctx, tile, "ak9")
	if err != nil || !res.Found {
		t.Fatalf("read res=%+v err=%v", res, err)
	}
	coord.Repair.Wait()
	if r, ok := c.net.stores[owners[0]].Get("ak9"); !ok || r.Event.Updated != 5 {
		t.Fatalf("missing copy not repaired: %+v %v", r, ok)
	}
	if st := coord.Repair.Stats(); st.Repaired != 1 || st.Failed != 0 {
		t.Fatalf("stats %+v", st)
	}
}

// A repair to a replica that went down after replying is counted as failed.
// A read of an id no replica has repairs nothing.
func TestReadRepairCountsFailuresAndIgnoresAbsent(t *testing.T) {
	c := newRepairCluster()
	tile := ingest.Tile("0_0")
	owners := c.ring.Owners(string(tile), 3)
	coord := c.coords[owners[0]]
	if _, err := coord.Read(context.Background(), tile, "nope"); err != nil {
		t.Fatal(err)
	}
	coord.Repair.Wait()
	if st := coord.Repair.Stats(); st != (RepairStats{}) {
		t.Fatalf("absent id repaired: %+v", st)
	}

	// Drive repair directly: owners[1] replied without the record, then
	// went down before the repair write.
	c.net.setDown(true, owners[1])
	newest := rec("x", tile, 3)
	seen := []reply{{node: owners[0], rec: newest, found: true}, {node: owners[1]}}
	coord.Repair.wg.Add(1)
	coord.repair(seen, nil, 0)
	if st := coord.Repair.Stats(); st != (RepairStats{Reads: 1, Failed: 1}) {
		t.Fatalf("stats %+v", st)
	}
}

// A reply that arrives after the quorum and is newer than the answer makes
// the replicas that answered first stale; they are repaired with it.
func TestReadRepairUsesNewerLateReply(t *testing.T) {
	c := newRepairCluster()
	tile := ingest.Tile("5_5")
	owners := c.ring.Owners(string(tile), 3)
	old, newer := rec("e", tile, 1), rec("e", tile, 9)
	for _, n := range owners[:2] {
		c.net.stores[n].Put(old)
	}
	c.net.stores[owners[2]].Put(newer)
	coord := c.coords[owners[0]]
	late := make(chan reply, 1)
	late <- reply{node: owners[2], rec: newer, found: true}
	seen := []reply{{node: owners[0], rec: old, found: true}, {node: owners[1], rec: old, found: true}}
	coord.Repair.wg.Add(1)
	coord.repair(seen, late, 1)
	for _, n := range owners {
		if r, _ := c.net.stores[n].Get("e"); r.Event.Updated != 9 {
			t.Fatalf("%s holds v%d, want v9", n, r.Event.Updated)
		}
	}
	if st := coord.Repair.Stats(); st != (RepairStats{Reads: 1, Repaired: 2}) {
		t.Fatalf("stats %+v", st)
	}
}

// Without Repair set, reads never write.
func TestNoReadRepairByDefault(t *testing.T) {
	c := newCluster(DefaultConfig, "n1", "n2", "n3")
	tile := ingest.Tile("1_1")
	c.net.stores["n1"].Put(rec("a", tile, 1))
	for i := 0; i < 5; i++ {
		if _, err := c.coords["n1"].Read(context.Background(), tile, "a"); err != nil {
			t.Fatal(err)
		}
	}
	for _, n := range []string{"n2", "n3"} {
		if _, ok := c.net.stores[n].Get("a"); ok {
			t.Fatalf("%s written by a read with repair off", n)
		}
	}
}
