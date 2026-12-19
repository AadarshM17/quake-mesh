package store

import (
	"fmt"
	"math/rand"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/replay"
)

func rec(id string, updated int64, origin string, ids ...string) Record {
	return Record{
		Event:  ingest.Event{ID: id, IDs: ids, Updated: updated, Tile: "19_-156"},
		Origin: origin,
	}
}

func TestNewerOrder(t *testing.T) {
	a := rec("a", 10, "n1")
	if !Newer(rec("a", 11, "n1"), a) {
		t.Error("later updated time must win")
	}
	if !Newer(rec("a", 10, "n2"), a) {
		t.Error("equal time: higher origin must win")
	}
	if !Newer(rec("b", 10, "n1"), a) {
		t.Error("equal time and origin: higher id must win")
	}
	if Newer(a, a) {
		t.Error("a record is not newer than itself")
	}
}

func TestPutAndGet(t *testing.T) {
	s := New()
	if !s.Put(rec("us1", 100, "n1")) {
		t.Fatal("first put must apply")
	}
	if s.Put(rec("us1", 100, "n1")) {
		t.Fatal("identical put must not apply")
	}
	if s.Put(rec("us1", 90, "n1")) {
		t.Fatal("older revision must not apply")
	}
	if !s.Put(rec("us1", 200, "n1")) {
		t.Fatal("newer revision must apply")
	}
	got, ok := s.Get("us1")
	if !ok || got.Event.Updated != 200 {
		t.Fatalf("got %+v %v", got, ok)
	}
	if _, ok := s.Get("missing"); ok {
		t.Fatal("unexpected record")
	}
}

// Two networks report the same quake separately, then USGS publishes the
// merged event listing both ids. The store must end with one record.
func TestMergeByIDs(t *testing.T) {
	s := New()
	s.Put(rec("hv74081826", 100, "n1", "hv74081826"))
	s.Put(rec("us7000lvjc", 150, "n1", "us7000lvjc"))
	if st := s.Stats(); st.Events != 2 {
		t.Fatalf("before merge: %+v", st)
	}
	s.Put(rec("hv74081826", 300, "n1", "hv74081826", "us7000lvjc"))
	st := s.Stats()
	if st.Events != 1 || st.Aliases != 1 {
		t.Fatalf("after merge: %+v, want 1 event and 1 alias", st)
	}
	for _, id := range []string{"hv74081826", "us7000lvjc"} {
		r, ok := s.Get(id)
		if !ok || r.Event.ID != "hv74081826" || r.Event.Updated != 300 {
			t.Fatalf("Get(%s) = %+v %v", id, r, ok)
		}
	}
	if got := s.Tile("19_-156"); len(got) != 1 {
		t.Fatalf("tile has %d records", len(got))
	}
}

// An older record that shares an id with a newer stored one only adds its
// ids as aliases.
func TestMergeOlderRecordAddsAlias(t *testing.T) {
	s := New()
	s.Put(rec("us1", 300, "n1", "us1"))
	if !s.Put(rec("ci9", 100, "n1", "ci9", "us1")) {
		t.Fatal("new alias must count as a change")
	}
	r, ok := s.Get("ci9")
	if !ok || r.Event.ID != "us1" || !reflect.DeepEqual(r.Event.IDs, []string{"ci9", "us1"}) {
		t.Fatalf("Get(ci9) = %+v", r)
	}
}

func TestTileMoveOnRevision(t *testing.T) {
	s := New()
	a := rec("us1", 1, "n1")
	s.Put(a)
	b := rec("us1", 2, "n1")
	b.Event.Tile = "20_-156"
	s.Put(b)
	if len(s.Tile("19_-156")) != 0 || len(s.Tile("20_-156")) != 1 {
		t.Fatal("revision did not move the event to its new tile")
	}
	if st := s.Stats(); st.Tiles != 1 {
		t.Fatalf("tiles = %d", st.Tiles)
	}
}

// Order independence on the real extract plus derived single-network
// versions of every merged event (older updated time, one id each).
func TestOrderIndependenceOnFixture(t *testing.T) {
	f, err := os.Open("../../testdata/usgs_2024-01_m2.5_first1000.geojson")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	evs, _, err := ingest.ParseFeatureCollection(f)
	if err != nil {
		t.Fatal(err)
	}
	var recs []Record
	for _, ev := range append(evs, replay.Derive(evs)...) { // derived, not from USGS
		recs = append(recs, Record{Event: ev, Origin: "n1"})
	}
	var first []Record
	for seed := int64(1); seed <= 5; seed++ {
		rng := rand.New(rand.NewSource(seed))
		rng.Shuffle(len(recs), func(i, j int) { recs[i], recs[j] = recs[j], recs[i] })
		s := New()
		for _, r := range recs {
			s.Put(r)
			if seed == 1 {
				s.Put(r) // duplicates must not matter
			}
		}
		all := s.All()
		if len(all) != 1000 {
			t.Fatalf("seed %d: %d events, want 1000", seed, len(all))
		}
		if first == nil {
			first = all
		} else if !reflect.DeepEqual(first, all) {
			t.Fatalf("seed %d: final state differs", seed)
		}
	}
}

func BenchmarkPut(b *testing.B) {
	s := New()
	recs := make([]Record, 1000)
	for i := range recs {
		recs[i] = rec(fmt.Sprintf("ev%d", i), int64(i), "n1")
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r := recs[i%len(recs)]
		r.Event.Updated += int64(i)
		s.Put(r)
	}
}

func TestDropTile(t *testing.T) {
	s := New()
	a := ingest.Tile("19_-156")
	b := ingest.Tile("37_137")
	s.Put(Record{Event: ingest.Event{ID: "hv1", IDs: []string{"hv1", "us1"}, Tile: a, Updated: 2}, Origin: "n1"})
	s.Put(Record{Event: ingest.Event{ID: "hv2", Tile: a, Updated: 1}, Origin: "n1"})
	s.Put(Record{Event: ingest.Event{ID: "jp1", Tile: b, Updated: 1}, Origin: "n1"})
	if got := s.DropTile(a); got != 2 {
		t.Fatalf("dropped %d, want 2", got)
	}
	if _, ok := s.Get("us1"); ok {
		t.Fatal("alias us1 still resolves")
	}
	if len(s.Tile(a)) != 0 {
		t.Fatal("tile a not empty")
	}
	if st := s.Stats(); st != (Stats{Events: 1, Tiles: 1, Aliases: 0}) {
		t.Fatalf("stats %+v", st)
	}
	if s.DropTile(a) != 0 {
		t.Fatal("second drop removed records")
	}
	// The id can be stored again.
	if !s.Put(Record{Event: ingest.Event{ID: "us1", Tile: a, Updated: 1}, Origin: "n2"}) {
		t.Fatal("re-put after drop")
	}
}

func TestResetForgetsEverything(t *testing.T) {
	s := New()
	s.Put(rec("us1", 100, "n1", "us1", "ak1"))
	s.Put(rec("us2", 100, "n1"))
	s.Reset()
	if st := s.Stats(); st != (Stats{}) {
		t.Fatalf("stats after reset %+v", st)
	}
	if _, ok := s.Get("ak1"); ok {
		t.Fatal("alias survived reset")
	}
	if len(s.Tile("19_-156")) != 0 || len(s.All()) != 0 {
		t.Fatal("records survived reset")
	}
	if !s.Put(rec("us1", 100, "n1")) {
		t.Fatal("put after reset must apply")
	}
}

func TestInTiles(t *testing.T) {
	s := New()
	for _, e := range []struct {
		id   string
		tile ingest.Tile
	}{{"b", "37_137"}, {"a", "37_137"}, {"c", "-23_179"}, {"d", "0_0"}} {
		s.Put(Record{Event: ingest.Event{ID: e.id, Updated: 1, Tile: e.tile}, Origin: "n1"})
	}
	got := s.InTiles(map[ingest.Tile]bool{"37_137": true, "-23_179": true, "5_5": true})
	var ids []string
	for _, r := range got {
		ids = append(ids, r.Event.ID)
	}
	if strings.Join(ids, ",") != "a,b,c" {
		t.Fatalf("InTiles = %v, want a,b,c", ids)
	}
	if got := s.InTiles(map[ingest.Tile]bool{"5_5": true}); len(got) != 0 {
		t.Fatalf("empty tile returned %v", got)
	}
}
