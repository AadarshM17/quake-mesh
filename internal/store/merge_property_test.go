package store

import (
	"fmt"
	"math/rand"
	"reflect"
	"sort"
	"testing"
	"testing/quick"

	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/replay"
)

// The convergence argument treats a store as a state and merging two stores
// as putting every record of one into a copy of the other. Replicas converge
// only if that merge is commutative, associative and idempotent: then any
// exchange pattern (handoff, read repair, anti-entropy) that eventually
// delivers the same records ends in the same state. These properties check
// it with testing/quick, over random records and over real USGS records.

// recordSet is a random set of records that collide often: ids come from a
// small pool, every record lists a random subset of the pool as its network
// ids, and updated times and origins come from small ranges so ties happen.
//
// The content of a version (place, tile, magnitude) is a function of its
// (id, updated, origin) key. USGS gives a revision a new updated time, so two
// different contents under one key do not occur, and Newer cannot order them.
type recordSet []Record

var idPool = []string{"ak1", "ci2", "hv3", "nc4", "nn5", "pr6", "tx7", "us8", "uu9", "uw0"}

func (recordSet) Generate(r *rand.Rand, size int) reflect.Value {
	n := r.Intn(min(size, 12) + 1)
	out := make(recordSet, n)
	for i := range out {
		id := idPool[r.Intn(len(idPool))]
		ids := []string{id}
		for _, other := range idPool {
			if r.Intn(6) == 0 {
				ids = append(ids, other)
			}
		}
		out[i] = version(id, int64(r.Intn(5)), fmt.Sprintf("n%d", 1+r.Intn(3)), ids)
	}
	return reflect.ValueOf(out)
}

func version(id string, updated int64, origin string, ids []string) Record {
	k := keyHash(id, updated, origin)
	mag := float64(k%60) / 10
	return Record{
		Event: ingest.Event{
			ID: id, IDs: ids, Updated: updated, Time: 1000,
			Mag: &mag, Place: fmt.Sprintf("place %d", k%7),
			Tile: ingest.Tile(fmt.Sprintf("%d_0", k%3)),
		},
		Origin: origin,
	}
}

// keyHash is a tiny deterministic hash of a version key.
func keyHash(id string, updated int64, origin string) uint64 {
	h := uint64(14695981039346656037)
	for _, b := range []byte(fmt.Sprintf("%s|%d|%s", id, updated, origin)) {
		h ^= uint64(b)
		h *= 1099511628211
	}
	return h
}

func fromRecords(rs []Record) *Store {
	s := New()
	for _, r := range rs {
		s.Put(r)
	}
	return s
}

// merge returns a new store holding a's state with every record of b put in.
func merge(a, b *Store) *Store {
	s := fromRecords(a.All())
	for _, r := range b.All() {
		s.Put(r)
	}
	return s
}

// state is everything a reader can observe: the records, the alias table and
// the tile index.
type state struct {
	Records []Record
	Alias   map[string]string
	Tiles   map[ingest.Tile][]string
}

func stateOf(s *Store) state {
	s.mu.RLock()
	defer s.mu.RUnlock()
	st := state{Alias: map[string]string{}, Tiles: map[ingest.Tile][]string{}}
	for k, v := range s.alias {
		st.Alias[k] = v
	}
	for t, ids := range s.tiles {
		for id := range ids {
			st.Tiles[t] = append(st.Tiles[t], id)
		}
		sort.Strings(st.Tiles[t])
	}
	st.Records = make([]Record, 0, len(s.records))
	for _, r := range s.records {
		st.Records = append(st.Records, r)
	}
	sort.Slice(st.Records, func(i, j int) bool { return st.Records[i].Event.ID < st.Records[j].Event.ID })
	return st
}

func sameState(a, b *Store) bool { return reflect.DeepEqual(stateOf(a), stateOf(b)) }

// checkMergeProperties runs the properties over record sets of type S, whose
// Generate method decides where the records come from.
func checkMergeProperties[S interface {
	~[]Record
	quick.Generator
}](t *testing.T, cfg *quick.Config) {
	t.Helper()
	commutative := func(x, y S) bool {
		a, b := fromRecords(x), fromRecords(y)
		return sameState(merge(a, b), merge(b, a))
	}
	associative := func(x, y, z S) bool {
		a, b, c := fromRecords(x), fromRecords(y), fromRecords(z)
		return sameState(merge(merge(a, b), c), merge(a, merge(b, c)))
	}
	idempotent := func(x S) bool {
		a := fromRecords(x)
		return sameState(merge(a, a), a)
	}
	// Putting the same records in any order gives the same state as putting
	// them in the given order (Put is the merge of a single record).
	orderFree := func(x S, seed int64) bool {
		y := append(S(nil), x...)
		rand.New(rand.NewSource(seed)).Shuffle(len(y), func(i, j int) { y[i], y[j] = y[j], y[i] })
		return sameState(fromRecords(x), fromRecords(y))
	}
	for name, f := range map[string]any{
		"commutative": commutative, "associative": associative,
		"idempotent": idempotent, "order-free": orderFree,
	} {
		if err := quick.Check(f, cfg); err != nil {
			t.Errorf("merge is not %s: %v", name, err)
		}
	}
}

func TestMergePropertiesRandom(t *testing.T) {
	checkMergeProperties[recordSet](t, &quick.Config{MaxCount: 2000, Rand: rand.New(rand.NewSource(1))})
}

// realPool is the committed USGS extract plus derived older single-network
// versions of every event that lists more than one network id. The derived
// versions are not USGS revisions; see replay.Derive.
func realPool(t *testing.T) []Record {
	t.Helper()
	evs, _, err := replay.Load("../../testdata/usgs_2024-01_m2.5_first1000.geojson")
	if err != nil {
		t.Fatal(err)
	}
	var pool []Record
	for _, ev := range append(evs, replay.Derive(evs)...) {
		pool = append(pool, Record{Event: ev, Origin: "n1"})
	}
	return pool
}

// realRecords is realPool sorted by origin time, so a derived version sits
// next to the real event it comes from.
var realRecords []Record

// realSet draws up to 30 records from a 40-record window of realRecords, so
// the sets overlap and share network ids.
type realSet []Record

func (realSet) Generate(r *rand.Rand, size int) reflect.Value {
	start := r.Intn(len(realRecords) - 40)
	out := make(realSet, r.Intn(30))
	for i := range out {
		out[i] = realRecords[start+r.Intn(40)]
	}
	return reflect.ValueOf(out)
}

func TestMergePropertiesRealRecords(t *testing.T) {
	pool := realPool(t)
	sort.SliceStable(pool, func(i, j int) bool { return pool[i].Event.Time < pool[j].Event.Time })
	realRecords = pool
	checkMergeProperties[realSet](t, &quick.Config{MaxCount: 1000, Rand: rand.New(rand.NewSource(2))})

	// And over the whole pool split three ways.
	r := rand.New(rand.NewSource(3))
	var parts [3][]Record
	for _, rec := range pool {
		k := r.Intn(3)
		parts[k] = append(parts[k], rec)
	}
	a, b, c := fromRecords(parts[0]), fromRecords(parts[1]), fromRecords(parts[2])
	whole := fromRecords(pool)
	if !sameState(merge(a, b), merge(b, a)) {
		t.Error("whole pool: merge not commutative")
	}
	if !sameState(merge(merge(a, b), c), merge(a, merge(b, c))) {
		t.Error("whole pool: merge not associative")
	}
	if !sameState(merge(whole, whole), whole) {
		t.Error("whole pool: merge not idempotent")
	}
	if !sameState(merge(merge(a, b), c), whole) {
		t.Error("whole pool: merged parts differ from one store fed everything")
	}
	if st := whole.Stats(); st.Events != 1000 {
		t.Errorf("whole pool: %d events, want 1000", st.Events)
	}
}
