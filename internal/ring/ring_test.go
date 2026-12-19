package ring

import (
	"fmt"
	"testing"

	"github.com/AadarshM17/quake-mesh/internal/ingest"
)

func TestEmptyAndSmallRings(t *testing.T) {
	if got := New(8).Owners("19_-156", 3); got != nil {
		t.Fatalf("empty ring owners = %v", got)
	}
	r := New(8, "n1")
	if got := r.Owners("19_-156", 3); len(got) != 1 || got[0] != "n1" {
		t.Fatalf("single node owners = %v", got)
	}
	if r.Primary("x") != "n1" {
		t.Fatal("primary of single-node ring")
	}
}

// With one virtual node each, ownership can be worked out by hand from the
// point hashes: the key goes to the first point at or after its hash.
func TestOwnersFollowHashOrder(t *testing.T) {
	r := New(1, "a", "b", "c")
	ha, hb, hc := Hash("a#0"), Hash("b#0"), Hash("c#0")
	pts := map[uint64]string{ha: "a", hb: "b", hc: "c"}
	for _, key := range []string{"0_0", "19_-156", "37_137", "-60_10"} {
		hk := Hash(key)
		// pick the smallest point hash >= hk, else wrap to the smallest overall
		var best, min uint64 = 0, ^uint64(0)
		found := false
		for h := range pts {
			if h < min {
				min = h
			}
			if h >= hk && (!found || h < best) {
				best, found = h, true
			}
		}
		if !found {
			best = min
		}
		if got := r.Primary(key); got != pts[best] {
			t.Errorf("Primary(%s) = %s, want %s", key, got, pts[best])
		}
	}
}

func TestOwnersDistinctAndStable(t *testing.T) {
	r := New(64, "n1", "n2", "n3", "n4", "n5")
	for _, tile := range ingest.AllTiles()[:2000] {
		o := r.Owners(string(tile), 3)
		if len(o) != 3 || o[0] == o[1] || o[1] == o[2] || o[0] == o[2] {
			t.Fatalf("owners(%s) = %v", tile, o)
		}
	}
	r2 := New(64, "n5", "n4", "n3", "n2", "n1") // member order must not matter
	for _, tile := range ingest.AllTiles()[:2000] {
		if fmt.Sprint(r.Owners(string(tile), 3)) != fmt.Sprint(r2.Owners(string(tile), 3)) {
			t.Fatalf("ownership depends on member order at %s", tile)
		}
	}
}

// Every node's share of the 64,800 tiles must be within 25% of the fair share
// (12,960 tiles each for 5 nodes) at 128 virtual nodes.
func TestBalance(t *testing.T) {
	members := []string{"n1", "n2", "n3", "n4", "n5"}
	r := New(128, members...)
	counts := map[string]int{}
	tiles := ingest.AllTiles()
	for _, tile := range tiles {
		counts[r.Primary(string(tile))]++
	}
	fair := float64(len(tiles)) / float64(len(members))
	for _, m := range members {
		dev := (float64(counts[m]) - fair) / fair
		if dev < -0.25 || dev > 0.25 {
			t.Errorf("%s owns %d tiles, %.1f%% from fair share %.0f", m, counts[m], dev*100, fair)
		}
	}
}

// Adding a sixth node must only move tiles to the new node, and roughly
// 1/6 of them (checked as between 10% and 25%).
func TestMinimalMovementOnJoinAndLeave(t *testing.T) {
	r := New(128, "n1", "n2", "n3", "n4", "n5")
	tiles := ingest.AllTiles()
	before := make([]string, len(tiles))
	for i, tile := range tiles {
		before[i] = r.Primary(string(tile))
	}
	r.Add("n6")
	moved := 0
	for i, tile := range tiles {
		now := r.Primary(string(tile))
		if now != before[i] {
			moved++
			if now != "n6" {
				t.Fatalf("tile %s moved %s -> %s, not to the new node", tile, before[i], now)
			}
		}
	}
	frac := float64(moved) / float64(len(tiles))
	if frac < 0.10 || frac > 0.25 {
		t.Fatalf("moved fraction %.3f outside [0.10, 0.25]", frac)
	}
	r.Remove("n6")
	for i, tile := range tiles {
		if r.Primary(string(tile)) != before[i] {
			t.Fatalf("removing n6 did not restore ownership of %s", tile)
		}
	}
	if fmt.Sprint(r.Members()) != "[n1 n2 n3 n4 n5]" {
		t.Fatalf("members = %v", r.Members())
	}
}

func BenchmarkOwners(b *testing.B) {
	r := New(128, "n1", "n2", "n3", "n4", "n5")
	tiles := ingest.AllTiles()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r.Owners(string(tiles[i%len(tiles)]), 3)
	}
}

func TestCloneAndSetMembers(t *testing.T) {
	r := New(128, "n1", "n2", "n3")
	c := r.Clone()
	added, removed := r.SetMembers([]string{"n1", "n3", "n4", "n5"})
	if fmt.Sprint(added, removed) != "[n4 n5] [n2]" {
		t.Fatalf("added %v removed %v", added, removed)
	}
	if fmt.Sprint(r.Members()) != "[n1 n3 n4 n5]" || fmt.Sprint(c.Members()) != "[n1 n2 n3]" {
		t.Fatalf("ring %v clone %v", r.Members(), c.Members())
	}
	// The clone keeps the old ownership.
	if got, want := c.Owners("19_-156", 3), New(128, "n1", "n2", "n3").Owners("19_-156", 3); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("clone owners %v, want %v", got, want)
	}
	// SetMembers gives the same ring as building it from scratch.
	fresh := New(128, "n5", "n4", "n3", "n1")
	for _, tile := range ingest.AllTiles()[:2000] {
		if fmt.Sprint(r.Owners(string(tile), 3)) != fmt.Sprint(fresh.Owners(string(tile), 3)) {
			t.Fatalf("SetMembers ring differs at %s", tile)
		}
	}
	if a, rm := r.SetMembers([]string{"n5", "n4", "n3", "n1"}); a != nil || rm != nil {
		t.Fatalf("no-op SetMembers changed %v %v", a, rm)
	}
}

func TestVersionMovesOnlyOnMembershipChange(t *testing.T) {
	r := New(8, "a", "b")
	if v := r.Version(); v != 1 {
		t.Fatalf("new ring version %d, want 1", v)
	}
	r.Add("a")    // already a member
	r.Remove("z") // never a member
	r.SetMembers([]string{"b", "a"})
	if v := r.Version(); v != 1 {
		t.Fatalf("no-op changes moved the version to %d", v)
	}
	r.Add("c")
	r.Remove("a")
	r.SetMembers([]string{"a", "b"})
	if v := r.Version(); v != 4 {
		t.Fatalf("version after three changes %d, want 4", v)
	}
	c := r.Clone()
	if c.Version() != 4 {
		t.Fatalf("clone version %d, want 4", c.Version())
	}
	c.Add("d")
	if r.Version() != 4 || c.Version() != 5 {
		t.Fatalf("clone and ring versions %d and %d, want 5 and 4", c.Version(), r.Version())
	}
}
