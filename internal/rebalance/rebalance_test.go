package rebalance

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/AadarshM17/quake-mesh/internal/gossip"
	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/replay"
	"github.com/AadarshM17/quake-mesh/internal/replicate"
	"github.com/AadarshM17/quake-mesh/internal/ring"
	"github.com/AadarshM17/quake-mesh/internal/store"
)

const fixture = "../../testdata/usgs_2024-01_m2.5_first1000.geojson"

// memNet delivers puts straight into per-node stores; puts to a node in
// refuse fail.
type memNet struct {
	mu     sync.Mutex
	stores map[string]*store.Store
	refuse map[string]bool
}

func (m *memNet) PutReplica(_ context.Context, node string, r store.Record) error {
	m.mu.Lock()
	st, ok := m.stores[node]
	bad := m.refuse[node]
	m.mu.Unlock()
	if !ok || bad {
		return errors.New("refused")
	}
	st.Put(r)
	return nil
}

func (m *memNet) GetReplica(context.Context, string, string) (store.Record, bool, error) {
	return store.Record{}, false, nil
}

func (m *memNet) holders(ids ...string) []Holder {
	var out []Holder
	for _, id := range ids {
		out = append(out, Holder{ID: id, Store: m.stores[id], Transport: m})
	}
	return out
}

// setup stores every fixture event on its 3 owners of a 5-node ring.
func setup(t *testing.T) (*memNet, *Rebalancer, []ingest.Event) {
	t.Helper()
	evs, _, err := replay.Load(fixture)
	if err != nil {
		t.Fatal(err)
	}
	ids := []string{"n1", "n2", "n3", "n4", "n5"}
	m := &memNet{stores: map[string]*store.Store{}, refuse: map[string]bool{}}
	for _, id := range append(ids, "n6") {
		m.stores[id] = store.New()
	}
	rg := ring.New(128, ids...)
	for _, ev := range evs {
		for _, o := range rg.Owners(string(ev.Tile), 3) {
			m.stores[o].Put(store.Record{Event: ev, Origin: o})
		}
	}
	return m, &Rebalancer{Ring: rg, N: 3, Gate: &replicate.Gate{}}, evs
}

// placement checks that each event is held by exactly its current owners
// among the given live nodes.
func placement(t *testing.T, m *memNet, rg *ring.Ring, evs []ingest.Event, live []string) {
	t.Helper()
	for _, ev := range evs {
		owners := rg.Owners(string(ev.Tile), 3)
		var on []string
		for _, id := range live {
			if _, ok := m.stores[id].Get(ev.ID); ok {
				on = append(on, id)
			}
		}
		if len(on) != 3 {
			t.Fatalf("%s on %v, owners %v", ev.ID, on, owners)
		}
		for _, o := range owners {
			if !contains(on, o) {
				t.Fatalf("%s on %v, owners %v", ev.ID, on, owners)
			}
		}
	}
}

func TestJoinThenLeaveKeepsThreeCopiesOnOwners(t *testing.T) {
	m, rb, evs := setup(t)
	ctx := context.Background()
	rep, err := rb.Apply(ctx, []string{"n1", "n2", "n3", "n4", "n5", "n6"}, m.holders("n1", "n2", "n3", "n4", "n5", "n6"))
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("join n6: %+v", rep)
	if fmt.Sprint(rep.Added, rep.Removed) != "[n6] []" || rep.Failed != 0 {
		t.Fatalf("join report %+v", rep)
	}
	// With 6 members and N=3 a new node should own about half the tiles it
	// shares in; anything from a quarter to two thirds of all tiles moving
	// would mean the diff is wrong.
	if rep.MovedTiles < rep.Tiles/4 || rep.MovedTiles > rep.Tiles*2/3 {
		t.Fatalf("moved %d of %d tiles", rep.MovedTiles, rep.Tiles)
	}
	placement(t, m, rb.Ring, evs, []string{"n1", "n2", "n3", "n4", "n5", "n6"})
	if got := m.stores["n6"].Stats().Events; got == 0 || got != rep.Dropped {
		t.Fatalf("n6 holds %d events, %d dropped elsewhere", got, rep.Dropped)
	}

	// n3 dies: it is no holder, its tiles must come from the other owners.
	rep, err = rb.Apply(ctx, []string{"n1", "n2", "n4", "n5", "n6"}, m.holders("n1", "n2", "n4", "n5", "n6"))
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("n3 leaves: %+v", rep)
	if fmt.Sprint(rep.Added, rep.Removed) != "[] [n3]" {
		t.Fatalf("leave report %+v", rep)
	}
	placement(t, m, rb.Ring, evs, []string{"n1", "n2", "n4", "n5", "n6"})

	// The same member list again moves nothing.
	if rep, err := rb.Apply(ctx, []string{"n6", "n5", "n4", "n2", "n1"}, m.holders("n1")); err != nil || rep.MovedTiles != 0 || rep.Sent != 0 {
		t.Fatalf("no-op change: %+v %v", rep, err)
	}
	if st := rb.Stats(); st.Changes != 2 {
		t.Fatalf("stats %+v", st)
	}
}

func TestFailedSendKeepsTheOldCopy(t *testing.T) {
	m, rb, evs := setup(t)
	m.refuse["n6"] = true
	rep, err := rb.Apply(context.Background(), []string{"n1", "n2", "n3", "n4", "n5", "n6"}, m.holders("n1", "n2", "n3", "n4", "n5", "n6"))
	if err == nil || rep.Failed == 0 || rep.Sent != 0 || rep.Dropped != 0 {
		t.Fatalf("report %+v err %v", rep, err)
	}
	// Nothing was lost: every event is still on its 3 old owners.
	old := ring.New(128, "n1", "n2", "n3", "n4", "n5")
	for _, ev := range evs {
		for _, o := range old.Owners(string(ev.Tile), 3) {
			if _, ok := m.stores[o].Get(ev.ID); !ok {
				t.Fatalf("%s lost from %s", ev.ID, o)
			}
		}
	}
}

func TestForgetsHintsForRemovedMembers(t *testing.T) {
	m, rb, _ := setup(t)
	h := replicate.NewHints(0)
	h.Add("n3", store.Record{Event: ingest.Event{ID: "x", Tile: "0_0"}})
	h.Add("n2", store.Record{Event: ingest.Event{ID: "x", Tile: "0_0"}})
	hs := m.holders("n1", "n2", "n4", "n5")
	hs[0].Hints = h
	rep, err := rb.Apply(context.Background(), []string{"n1", "n2", "n4", "n5"}, hs)
	if err != nil || rep.HintsGone != 1 {
		t.Fatalf("report %+v err %v", rep, err)
	}
	if st := h.Stats(); st.Pending != 1 || st.ByTarget["n2"] != 1 {
		t.Fatalf("hints %+v", st)
	}
}

func TestEmptyMemberListIsRefused(t *testing.T) {
	_, rb, _ := setup(t)
	if _, err := rb.Apply(context.Background(), nil, nil); !errors.Is(err, ErrNoMembers) {
		t.Fatalf("err %v", err)
	}
	if len(rb.Ring.Members()) != 5 {
		t.Fatal("ring changed")
	}
}

func TestMembersFromGossipView(t *testing.T) {
	view := []gossip.Member{
		{ID: "n3", State: gossip.Dead}, {ID: "n2", State: gossip.Suspect},
		{ID: "n1", State: gossip.Alive}, {ID: "n6", State: gossip.Alive, Incarnation: 1},
	}
	if got := fmt.Sprint(Members(view)); got != "[n1 n2 n6]" {
		t.Fatalf("members %s", got)
	}
}

func TestDiffIgnoresPrimaryOnlyChanges(t *testing.T) {
	a := ring.New(128, "n1", "n2", "n3")
	b := ring.New(128, "n1", "n2", "n3", "n4")
	tiles := ingest.AllTiles()
	moves := Diff(a, b, 3, tiles)
	for _, mv := range moves {
		if len(mv.Gained) != 1 || mv.Gained[0] != "n4" {
			t.Fatalf("tile %s gained %v", mv.Tile, mv.Gained)
		}
	}
	// With 3 members and N=3 every tile was on every node, so the tiles
	// that moved are exactly those n4 now owns.
	own := 0
	for _, t := range tiles {
		if contains(b.Owners(string(t), 3), "n4") {
			own++
		}
	}
	if own != len(moves) {
		t.Fatalf("%d moves, n4 owns %d tiles", len(moves), own)
	}
	if len(Diff(a, a.Clone(), 3, tiles)) != 0 {
		t.Fatal("identical rings differ")
	}
}

// An old owner that missed records (here n1 lost everything) does not stop
// the new owner from getting them: the other old owners send them too.
func TestRecordsOneOldOwnerMissedStillMove(t *testing.T) {
	m, rb, evs := setup(t)
	m.stores["n1"] = store.New()
	all := []string{"n1", "n2", "n3", "n4", "n5", "n6"}
	if _, err := rb.Apply(context.Background(), all, m.holders(all...)); err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, ev := range evs {
		if contains(rb.Ring.Owners(string(ev.Tile), 3), "n6") {
			n++
			if _, ok := m.stores["n6"].Get(ev.ID); !ok {
				t.Fatalf("n6 owns %s but lacks it", ev.ID)
			}
		}
	}
	if n == 0 {
		t.Fatal("n6 owns no fixture event")
	}
}
