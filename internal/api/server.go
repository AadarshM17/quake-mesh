// Package api is the node's JSON-over-HTTP interface and the client that
// nodes use to reach each other.
//
// Client-facing routes coordinate a quorum operation across the tile's
// replicas; /replica routes touch only the receiving node's local store and
// are what coordinators call on each other.
package api

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"

	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/replicate"
	"github.com/AadarshM17/quake-mesh/internal/store"
)

// maxBody caps request bodies; one event is well under 4 KiB.
const maxBody = 64 << 10

// Server serves one node.
type Server struct {
	Coord *replicate.Coordinator
	Log   *slog.Logger
}

// Status is the body of GET /cluster/status.
type Status struct {
	Node         string           `json:"node"`
	Members      []string         `json:"members"`
	Config       replicate.Config `json:"config"`
	Store        store.Stats      `json:"store"`
	PrimaryTiles int              `json:"primaryTiles"` // tiles this node polls
	// Hints counts this node's hinted-handoff queue; absent when the node
	// keeps no hints.
	Hints *replicate.HintStats `json:"hints,omitempty"`
	// ReadRepair counts repair writes this node made as a read
	// coordinator; absent when read repair is off.
	ReadRepair *replicate.RepairStats `json:"readRepair,omitempty"`
}

// Handler returns the routing table.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("PUT /events/{id}", s.putEvent)
	mux.HandleFunc("GET /events/{id}", s.getEvent)
	mux.HandleFunc("PUT /replica/events/{id}", s.putReplica)
	mux.HandleFunc("GET /replica/events/{id}", s.getReplica)
	mux.HandleFunc("GET /tiles/{tile}/events", s.tileEvents)
	mux.HandleFunc("GET /cluster/status", s.status)
	return mux
}

func (s *Server) putEvent(w http.ResponseWriter, r *http.Request) {
	var ev ingest.Event
	if !decode(w, r, &ev) {
		return
	}
	id := r.PathValue("id")
	if ev.ID == "" {
		ev.ID = id
	}
	if ev.ID != id {
		writeErr(w, http.StatusBadRequest, "event id does not match path")
		return
	}
	if ev.Lat < -90 || ev.Lat > 90 || ev.Lon < -180 || ev.Lon > 180 {
		writeErr(w, http.StatusBadRequest, "coordinates out of range")
		return
	}
	// The server, not the client, decides placement.
	ev.Tile = ingest.TileOf(ev.Lat, ev.Lon)
	ev.IDs = ingest.NormaliseIDs(strings.Join(ev.IDs, ","), ev.ID)
	res, err := s.Coord.Write(r.Context(), store.Record{Event: ev, Origin: s.Coord.Self})
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) getEvent(w http.ResponseWriter, r *http.Request) {
	tile := ingest.Tile(r.URL.Query().Get("tile"))
	if tile == "" {
		writeErr(w, http.StatusBadRequest, "tile query parameter is required")
		return
	}
	res, err := s.Coord.Read(r.Context(), tile, r.PathValue("id"))
	if err != nil {
		s.fail(w, err)
		return
	}
	if !res.Found {
		writeJSON(w, http.StatusNotFound, res)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) putReplica(w http.ResponseWriter, r *http.Request) {
	var rec store.Record
	if !decode(w, r, &rec) {
		return
	}
	if rec.Event.ID != r.PathValue("id") {
		writeErr(w, http.StatusBadRequest, "event id does not match path")
		return
	}
	applied := s.Coord.Local.Put(rec)
	writeJSON(w, http.StatusOK, map[string]bool{"applied": applied})
}

func (s *Server) getReplica(w http.ResponseWriter, r *http.Request) {
	rec, ok := s.Coord.Local.Get(r.PathValue("id"))
	if !ok {
		writeErr(w, http.StatusNotFound, "not found")
		return
	}
	writeJSON(w, http.StatusOK, rec)
}

func (s *Server) tileEvents(w http.ResponseWriter, r *http.Request) {
	tile := ingest.Tile(r.PathValue("tile"))
	writeJSON(w, http.StatusOK, map[string]any{
		"tile":   tile,
		"node":   s.Coord.Self,
		"events": s.Coord.Local.Tile(tile),
	})
}

func (s *Server) status(w http.ResponseWriter, _ *http.Request) {
	primary := 0
	for _, t := range ingest.AllTiles() {
		if s.Coord.Ring.Primary(string(t)) == s.Coord.Self {
			primary++
		}
	}
	st := Status{
		Node:         s.Coord.Self,
		Members:      s.Coord.Ring.Members(),
		Config:       s.Coord.Config,
		Store:        s.Coord.Local.Stats(),
		PrimaryTiles: primary,
	}
	if s.Coord.Hints != nil {
		hs := s.Coord.Hints.Stats()
		st.Hints = &hs
	}
	if s.Coord.Repair != nil {
		rs := s.Coord.Repair.Stats()
		st.ReadRepair = &rs
	}
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) fail(w http.ResponseWriter, err error) {
	if s.Log != nil {
		s.Log.Warn("request failed", "node", s.Coord.Self, "err", err)
	}
	if errors.Is(err, replicate.ErrQuorum) {
		writeErr(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	writeErr(w, http.StatusInternalServerError, err.Error())
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		writeErr(w, http.StatusBadRequest, "bad json: "+err.Error())
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
