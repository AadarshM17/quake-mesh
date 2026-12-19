package antientropy

import (
	"context"
	"errors"
	"math/rand"
	"reflect"
	"sort"
	"sync"
	"testing"

	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/replay"
	"github.com/AadarshM17/quake-mesh/internal/ring"
	"github.com/AadarshM17/quake-mesh/internal/store"
)

const fixture = "../../testdata/usgs_2024-01_m2.5_first1000.geojson"

// memPeer calls other nodes' Serve methods and stores directly, and records
// every record that crosses it so tests can check what was transferred.
type memPeer struct {
	nodes map[string]*Node

	mu        sync.Mutex
	got, sent []string // ids fetched with GetReplica, sent with PutReplica
	calls     int
}

func (m *memPeer) count() {
	m.mu.Lock()
	m.calls++
	m.mu.Unlock()
}

func (m *memPeer) PutReplica(_ context.Context, node string, r store.Record) error {
	m.mu.Lock()
	m.sent = append(m.sent, r.Event.ID)
	m.mu.Unlock()
	m.nodes[node].Local.Put(r)
	return nil
}

func (m *memPeer) GetReplica(_ context.Context, node, id string) (store.Record, bool, error) {
	r, ok := m.nodes[node].Local.Get(id)
	if ok {
		m.mu.Lock()
		m.got = append(m.got, id)
		m.mu.Unlock()
	}
	return r, ok, nil
}

func (m *memPeer) Root(_ context.Context, node, with string) (TreeInfo, error) {
	m.count()
	return m.nodes[node].ServeRoot(with)
}

func (m *memPeer) Children(_ context.Context, node, with string, level int, idx []int) ([][]uint64, error) {
	m.count()
	return m.nodes[node].ServeChildren(with, level, idx)
}

func (m *memPeer) Leaves(_ context.Context, node, with string, idx []int) ([]TileDigestList, error) {
	m.count()
	return m.nodes[node].ServeLeaves(with, idx)
}

func pair() (*Node, *Node, *memPeer) {
	rg := ring.New(64, "a", "b")
	a := &Node{Self: "a", Ring: rg, N: 2, Local: store.New()}
	b := &Node{Self: "b", Ring: rg, N: 2, Local: store.New()}
	return a, b, &memPeer{nodes: map[string]*Node{"a": a, "b": b}}
}

func loadFixture(t *testing.T) []ingest.Event {
	t.Helper()
	evs, _, err := replay.Load(fixture)
	if err != nil {
		t.Fatal(err)
	}
	return evs
}

func sorted(ids []string) []string {
	out := append([]string{}, ids...)
	sort.Strings(out)
	return out
}

func TestTreeShape(t *testing.T) {
	st := store.New()
	tiles := ingest.AllTiles()
	tr := Build(st, tiles)
	// 64,800 leaves -> 4,050 -> 254 -> 16 -> 1.
	if tr.Leaves() != 64800 || tr.Height() != 4 || tr.Root() != 0 {
		t.Fatalf("empty tree: leaves %d height %d root %x", tr.Leaves(), tr.Height(), tr.Root())
	}
	if got := len(tr.Children(1, 4049)); got != 64800-4049*Fanout {
		t.Fatalf("last level-1 node has %d children", got)
	}
	if tr.Children(0, 0) != nil || tr.Children(4, 1) != nil {
		t.Fatal("children of a leaf or a missing node")
	}

	empty := Build(st, nil)
	if empty.Leaves() != 0 || empty.Height() != 0 || empty.Root() != 0 {
		t.Fatal("tree over no tiles")
	}
	one := Build(st, tiles[:1])
	if one.Height() != 0 || one.Leaves() != 1 {
		t.Fatal("tree over one tile")
	}
}

func TestRootTracksEveryDigestField(t *testing.T) {
	ev := ingest.Event{ID: "us1", IDs: []string{"us1"}, Updated: 10, Tile: "37_137"}
	tiles := []ingest.Tile{"36_137", "37_137", "38_137"}
	root := func(r store.Record) uint64 {
		st := store.New()
		st.Put(r)
		return Build(st, tiles).Root()
	}
	base := root(store.Record{Event: ev, Origin: "n1"})
	if base == 0 || base != root(store.Record{Event: ev, Origin: "n1"}) {
		t.Fatal("root is zero or not deterministic")
	}
	later := ev
	later.Updated = 11
	other := ev
	other.ID, other.IDs = "us2", []string{"us2"}
	for name, r := range map[string]store.Record{
		"updated": {Event: later, Origin: "n1"},
		"origin":  {Event: ev, Origin: "n2"},
		"id":      {Event: other, Origin: "n1"},
	} {
		if root(r) == base {
			t.Errorf("changing %s did not change the root", name)
		}
	}
}

// Two replicas of the 1,000-event USGS extract with seeded random
// divergence: some events only on one side, some with a newer version on one
// side. The newer versions are derived (updated + 60 s), not USGS
// revisions. One sync must leave both stores identical, and the records that
// crossed must be exactly the differing ones.
func TestSyncTransfersOnlyDifferingKeys(t *testing.T) {
	evs := loadFixture(t)
	for seed := int64(1); seed <= 5; seed++ {
		a, b, p := pair()
		rnd := rand.New(rand.NewSource(seed))
		var wantPull, wantPush []string // from a's point of view
		for _, ev := range evs {
			r := store.Record{Event: ev, Origin: "n1"}
			derived := r
			derived.Event.Updated += 60_000
			switch x := rnd.Float64(); {
			case x < 0.05: // only on b
				b.Local.Put(r)
				wantPull = append(wantPull, ev.ID)
			case x < 0.10: // only on a
				a.Local.Put(r)
				wantPush = append(wantPush, ev.ID)
			case x < 0.13: // b has a newer version
				a.Local.Put(r)
				b.Local.Put(derived)
				wantPull = append(wantPull, ev.ID)
			case x < 0.16: // a has a newer version
				a.Local.Put(derived)
				b.Local.Put(r)
				wantPush = append(wantPush, ev.ID)
			default:
				a.Local.Put(r)
				b.Local.Put(r)
			}
		}

		res, err := a.Sync(context.Background(), p, "b")
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(sorted(res.Pulled), sorted(wantPull)) || !reflect.DeepEqual(sorted(res.Pushed), sorted(wantPush)) {
			t.Fatalf("seed %d: pulled %d pushed %d, want %d and %d", seed, len(res.Pulled), len(res.Pushed), len(wantPull), len(wantPush))
		}
		// The transport saw the same ids and nothing else.
		if !reflect.DeepEqual(sorted(p.got), sorted(wantPull)) || !reflect.DeepEqual(sorted(p.sent), sorted(wantPush)) {
			t.Fatalf("seed %d: transport fetched %d and sent %d records, want %d and %d",
				seed, len(p.got), len(p.sent), len(wantPull), len(wantPush))
		}
		if !reflect.DeepEqual(a.Local.All(), b.Local.All()) || len(a.Local.All()) != len(evs) {
			t.Fatalf("seed %d: stores differ after sync", seed)
		}
		if a.Tree("b").Root() != b.Tree("a").Root() {
			t.Fatalf("seed %d: roots differ after sync", seed)
		}
		t.Logf("seed %d: %d of %d events differed (%d pulled, %d pushed) in %d of 64800 tiles; %d tree/digest requests",
			seed, len(wantPull)+len(wantPush), len(evs), len(wantPull), len(wantPush), res.Tiles, res.RoundTrips)

		// Converged replicas compare roots and stop.
		again, err := a.Sync(context.Background(), p, "b")
		if err != nil || !again.Equal || again.RoundTrips != 1 || len(again.Pulled)+len(again.Pushed) != 0 {
			t.Fatalf("seed %d: second sync %+v %v", seed, again, err)
		}
		st := a.Stats()
		if st.Syncs != 2 || st.Equal != 1 || st.Pulled != len(wantPull) || st.Pushed != len(wantPush) || st.Failed != 0 {
			t.Fatalf("seed %d: stats %+v", seed, st)
		}
	}
}

// A single changed record costs one request per tree level plus one for the
// leaf digests, and moves one record.
func TestSyncOneDifferenceWalksOnePath(t *testing.T) {
	evs := loadFixture(t)
	a, b, p := pair()
	for _, ev := range evs {
		r := store.Record{Event: ev, Origin: "n1"}
		a.Local.Put(r)
		b.Local.Put(r)
	}
	r := store.Record{Event: evs[500], Origin: "n1"}
	r.Event.Updated++ // derived newer version
	b.Local.Put(r)
	res, err := a.Sync(context.Background(), p, "b")
	if err != nil {
		t.Fatal(err)
	}
	// Root + 4 levels of children + 1 leaf request.
	if res.RoundTrips != 6 || res.Tiles != 1 || !reflect.DeepEqual(res.Pulled, []string{evs[500].ID}) || len(res.Pushed) != 0 {
		t.Fatalf("result %+v", res)
	}
}

func TestSharedTilesFollowTheRing(t *testing.T) {
	rg := ring.New(64, "n1", "n2", "n3", "n4", "n5")
	n1 := &Node{Self: "n1", Ring: rg, N: 3, Local: store.New()}
	n2 := &Node{Self: "n2", Ring: rg, N: 3, Local: store.New()}
	s12, s21 := n1.SharedTiles("n2"), n2.SharedTiles("n1")
	if len(s12) == 0 || !reflect.DeepEqual(s12, s21) {
		t.Fatalf("n1 and n2 disagree on shared tiles: %d vs %d", len(s12), len(s21))
	}
	for _, tile := range s12 {
		o := rg.Owners(string(tile), 3)
		if !contains(o, "n1") || !contains(o, "n2") {
			t.Fatalf("tile %s owned by %v", tile, o)
		}
	}
	if len(n1.SharedTiles("n1")) != 0 {
		t.Fatal("a node shares tiles with itself")
	}
	if _, err := n1.ServeRoot("n9"); !errors.Is(err, ErrUnknownPeer) {
		t.Fatalf("unknown peer: %v", err)
	}
	if _, err := n1.ServeChildren("n2", 0, []int{0}); !errors.Is(err, ErrBadNode) {
		t.Fatalf("children of a leaf: %v", err)
	}
	if _, err := n1.ServeLeaves("n2", []int{len(s12)}); !errors.Is(err, ErrBadNode) {
		t.Fatalf("leaf out of range: %v", err)
	}
}

// Concurrent callers asking for different peers share one scan of the
// ring, the lists match a per-tile check of the owners, and a membership
// change triggers exactly one new scan.
func TestSharedTilesScanRingOncePerMembership(t *testing.T) {
	rg := ring.New(64, "n1", "n2", "n3", "n4", "n5")
	n1 := &Node{Self: "n1", Ring: rg, N: 3, Local: store.New()}
	check := func(peers []string) {
		t.Helper()
		var wg sync.WaitGroup
		got := make([][]ingest.Tile, 4*len(peers))
		for i := range got {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				got[i] = n1.SharedTiles(peers[i%len(peers)])
			}(i)
		}
		wg.Wait()
		for i, p := range peers {
			var want []ingest.Tile
			for _, tile := range ingest.AllTiles() {
				o := rg.Owners(string(tile), 3)
				if contains(o, "n1") && contains(o, p) && p != "n1" {
					want = append(want, tile)
				}
			}
			if !reflect.DeepEqual(got[i], want) {
				t.Fatalf("n1 with %s: %d shared tiles, want %d", p, len(got[i]), len(want))
			}
		}
	}
	scans := func() int {
		n1.sharedMu.Lock()
		defer n1.sharedMu.Unlock()
		return n1.scans
	}
	check([]string{"n1", "n2", "n3", "n4", "n5", "n9"})
	if s := scans(); s != 1 {
		t.Fatalf("%d ring scans for one membership, want 1", s)
	}
	rg.Add("n6")
	check([]string{"n2", "n3", "n4", "n5", "n6"})
	if s := scans(); s != 2 {
		t.Fatalf("%d ring scans after one membership change, want 2", s)
	}
}

func contains(xs []string, x string) bool {
	for _, y := range xs {
		if y == x {
			return true
		}
	}
	return false
}
