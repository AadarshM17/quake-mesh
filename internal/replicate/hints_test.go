package replicate

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/AadarshM17/quake-mesh/internal/ingest"
)

func TestHintsKeepNewestPerTargetAndID(t *testing.T) {
	h := NewHints(10)
	if !h.Add("n2", rec("us1", "1_1", 5)) {
		t.Fatal("first hint refused")
	}
	if h.Add("n2", rec("us1", "1_1", 4)) {
		t.Fatal("older version replaced a newer hint")
	}
	if !h.Add("n2", rec("us1", "1_1", 6)) {
		t.Fatal("newer version refused")
	}
	h.Add("n3", rec("us1", "1_1", 6))
	st := h.Stats()
	if st.Pending != 2 || st.ByTarget["n2"] != 1 || st.ByTarget["n3"] != 1 || st.Stored != 3 {
		t.Fatalf("stats %+v", st)
	}
	if got := h.For("n2"); len(got) != 1 || got[0].Event.Updated != 6 {
		t.Fatalf("n2 hints %+v", got)
	}
}

func TestHintsAreBounded(t *testing.T) {
	h := NewHints(3)
	for i := 0; i < 5; i++ {
		h.Add("n2", rec(fmt.Sprintf("us%d", i), "1_1", 1))
	}
	// A newer version of a pending hint still fits: it replaces in place.
	if !h.Add("n2", rec("us0", "1_1", 2)) {
		t.Fatal("replacement refused at the bound")
	}
	st := h.Stats()
	if st.Pending != 3 || st.Dropped != 2 || st.Max != 3 {
		t.Fatalf("stats %+v", st)
	}
	if NewHints(0).Stats().Max != DefaultMaxHints {
		t.Fatal("default bound not applied")
	}
}

func TestDoneKeepsHintSupersededInFlight(t *testing.T) {
	h := NewHints(10)
	old := rec("us1", "1_1", 1)
	h.Add("n2", old)
	h.Add("n2", rec("us1", "1_1", 2)) // arrives while old is being delivered
	h.done("n2", old)
	if got := h.For("n2"); len(got) != 1 || got[0].Event.Updated != 2 {
		t.Fatalf("pending %+v", got)
	}
}

// A replica that is down during writes gets every one of them once it is
// back, through the coordinator's hints.
func TestHintedHandoffRedeliversAfterRecovery(t *testing.T) {
	c := newCluster(DefaultConfig, "n1", "n2", "n3", "n4", "n5")
	for _, co := range c.coords {
		co.Hints = NewHints(0)
	}
	tile := ingest.Tile("37_137")
	owners := c.ring.Owners(string(tile), 3)
	coord, down := c.coords[owners[0]], owners[2]
	c.net.setDown(true, down)
	const writes = 20
	for i := 0; i < writes; i++ {
		if _, err := coord.Write(context.Background(), rec(fmt.Sprintf("us%d", i), tile, int64(i+1))); err != nil {
			t.Fatal(err)
		}
	}
	waitPending(t, coord.Hints, writes)
	if coord.DeliverHints(context.Background()) != 0 {
		t.Fatal("delivered to a node that is still down")
	}
	if c.net.stores[down].Stats().Events != 0 {
		t.Fatal("down node stored events")
	}

	c.net.setDown(false, down)
	if n := coord.DeliverHints(context.Background()); n != writes {
		t.Fatalf("delivered %d hints, want %d", n, writes)
	}
	for i := 0; i < writes; i++ {
		r, ok := c.net.stores[down].Get(fmt.Sprintf("us%d", i))
		if !ok || r.Event.Updated != int64(i+1) {
			t.Fatalf("recovered replica missing us%d", i)
		}
	}
	st := coord.Hints.Stats()
	if st.Pending != 0 || st.Delivered != writes || len(st.ByTarget) != 0 {
		t.Fatalf("stats after handoff %+v", st)
	}
}

func TestRunHandoffDeliversInBackground(t *testing.T) {
	c := newCluster(DefaultConfig, "n1", "n2", "n3")
	co := c.coords["n1"]
	co.Hints = NewHints(0)
	c.net.setDown(true, "n2")
	if _, err := co.Write(context.Background(), rec("us1", "1_1", 1)); err != nil {
		t.Fatal(err)
	}
	waitPending(t, co.Hints, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go co.RunHandoff(ctx, 5*time.Millisecond)
	c.net.setDown(false, "n2")
	waitPending(t, co.Hints, 0)
	if _, ok := c.net.stores["n2"].Get("us1"); !ok {
		t.Fatal("n2 did not get the hinted write")
	}
}

func waitPending(t *testing.T, h *Hints, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for h.Stats().Pending != want {
		if time.Now().After(deadline) {
			t.Fatalf("pending = %d, want %d", h.Stats().Pending, want)
		}
		time.Sleep(time.Millisecond)
	}
}
