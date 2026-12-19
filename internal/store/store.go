// Package store is the per-node event store. Each event is a last-writer-wins
// register ordered by the USGS updated time, with the writing node's id and
// then the event id as tie-breaks. Records that share any network id (the
// USGS ids field) are treated as one quake: the store keeps the newest record
// under its own id and remembers every other id as an alias.
//
// Because the winner of a group depends only on the set of records seen, two
// stores that receive the same records in any order end in the same state.
package store

import (
	"sort"
	"sync"

	"github.com/AadarshM17/quake-mesh/internal/ingest"
)

// Record is an event plus the id of the node that first ingested it.
type Record struct {
	Event  ingest.Event `json:"event"`
	Origin string       `json:"origin"`
}

// Newer reports whether a wins over b in the LWW order.
func Newer(a, b Record) bool {
	if a.Event.Updated != b.Event.Updated {
		return a.Event.Updated > b.Event.Updated
	}
	if a.Origin != b.Origin {
		return a.Origin > b.Origin
	}
	return a.Event.ID > b.Event.ID
}

// Store holds records for one node. It is safe for concurrent use.
type Store struct {
	mu      sync.RWMutex
	records map[string]Record               // canonical id -> record
	alias   map[string]string               // any known id -> canonical id
	tiles   map[ingest.Tile]map[string]bool // tile -> canonical ids
	merged  int                             // records folded into another
}

// New returns an empty store.
func New() *Store {
	return &Store{
		records: map[string]Record{},
		alias:   map[string]string{},
		tiles:   map[ingest.Tile]map[string]bool{},
	}
}

// Put merges r into the store and reports whether the stored state changed.
func (s *Store) Put(r Record) bool {
	r.Event.IDs = ingest.NormaliseIDs(join(r.Event.IDs), r.Event.ID)
	s.mu.Lock()
	defer s.mu.Unlock()

	// Every stored record that shares an id with r belongs to the same quake.
	group := map[string]bool{}
	for _, id := range r.Event.IDs {
		if c, ok := s.alias[id]; ok {
			group[c] = true
		}
	}
	winner := r
	ids := append([]string(nil), r.Event.IDs...)
	for c := range group {
		old := s.records[c]
		ids = append(ids, old.Event.IDs...)
		if Newer(old, winner) {
			winner = old
		}
	}
	// The winner keeps its own id; the group's ids become its aliases.
	winner.Event.IDs = ingest.NormaliseIDs(join(ids), winner.Event.ID)

	if len(group) == 1 {
		for c := range group {
			if c == winner.Event.ID && equal(s.records[c], winner) {
				return false
			}
		}
	}
	for c := range group {
		s.removeLocked(c)
	}
	s.records[winner.Event.ID] = winner
	for _, id := range winner.Event.IDs {
		s.alias[id] = winner.Event.ID
	}
	t := s.tiles[winner.Event.Tile]
	if t == nil {
		t = map[string]bool{}
		s.tiles[winner.Event.Tile] = t
	}
	t[winner.Event.ID] = true
	return true
}

func (s *Store) removeLocked(c string) {
	old, ok := s.records[c]
	if !ok {
		return
	}
	delete(s.records, c)
	if t := s.tiles[old.Event.Tile]; t != nil {
		delete(t, c)
		if len(t) == 0 {
			delete(s.tiles, old.Event.Tile)
		}
	}
}

// Get returns the record stored for id, following aliases.
func (s *Store) Get(id string) (Record, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	c, ok := s.alias[id]
	if !ok {
		return Record{}, false
	}
	r, ok := s.records[c]
	return r, ok
}

// Tile returns the records in a tile, sorted by event id.
func (s *Store) Tile(t ingest.Tile) []Record {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Record, 0, len(s.tiles[t]))
	for id := range s.tiles[t] {
		out = append(out, s.records[id])
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Event.ID < out[j].Event.ID })
	return out
}

// InTiles returns the records of every stored tile in tiles, sorted by
// event id. It visits the tiles the store holds, not the set, so a query
// over many empty tiles costs no more than the store's size.
func (s *Store) InTiles(tiles map[ingest.Tile]bool) []Record {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []Record
	for t, ids := range s.tiles {
		if !tiles[t] {
			continue
		}
		for id := range ids {
			out = append(out, s.records[id])
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Event.ID < out[j].Event.ID })
	return out
}

// All returns every record, sorted by event id.
func (s *Store) All() []Record {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Record, 0, len(s.records))
	for _, r := range s.records {
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Event.ID < out[j].Event.ID })
	return out
}

// Stats is a point-in-time summary of the store.
type Stats struct {
	Events  int `json:"events"`
	Tiles   int `json:"tiles"`
	Aliases int `json:"aliases"` // ids that resolve to another event's record
}

// Stats returns counts for status pages.
func (s *Store) Stats() Stats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return Stats{Events: len(s.records), Tiles: len(s.tiles), Aliases: len(s.alias) - len(s.records)}
}

func equal(a, b Record) bool {
	if a.Origin != b.Origin || a.Event.ID != b.Event.ID || a.Event.Updated != b.Event.Updated {
		return false
	}
	if len(a.Event.IDs) != len(b.Event.IDs) {
		return false
	}
	for i := range a.Event.IDs {
		if a.Event.IDs[i] != b.Event.IDs[i] {
			return false
		}
	}
	return true
}

func join(ids []string) string {
	n := 0
	for _, id := range ids {
		n += len(id) + 1
	}
	b := make([]byte, 0, n)
	for i, id := range ids {
		if i > 0 {
			b = append(b, ',')
		}
		b = append(b, id...)
	}
	return string(b)
}

// Reset drops every record and alias, as a node that keeps its store in
// memory loses it when its process crashes.
func (s *Store) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records = map[string]Record{}
	s.alias = map[string]string{}
	s.tiles = map[ingest.Tile]map[string]bool{}
	s.merged = 0
}

// DropTile removes every record in tile, with the aliases that resolve to
// them, and returns how many records it removed. A node calls it for a tile
// it no longer owns once the new owners hold the records.
func (s *Store) DropTile(t ingest.Tile) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := s.tiles[t]
	n := 0
	for c := range ids {
		r := s.records[c]
		for _, id := range r.Event.IDs {
			if s.alias[id] == c {
				delete(s.alias, id)
			}
		}
		delete(s.alias, c)
		delete(s.records, c)
		n++
	}
	delete(s.tiles, t)
	return n
}
