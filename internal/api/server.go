// Package api is the node's JSON-over-HTTP interface and the client that
// nodes use to reach each other.
//
// Client-facing routes coordinate a quorum operation across the tile's
// replicas; /replica routes touch only the receiving node's local store and
// are what coordinators call on each other.
package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/AadarshM17/quake-mesh/internal/antientropy"
	"github.com/AadarshM17/quake-mesh/internal/gossip"
	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/rebalance"
	"github.com/AadarshM17/quake-mesh/internal/replicate"
	"github.com/AadarshM17/quake-mesh/internal/store"
)

// maxBody caps request bodies; one event is well under 4 KiB.
const maxBody = 64 << 10

// Server serves one node.
type Server struct {
	Coord *replicate.Coordinator
	// AE, if set, serves the Merkle trees co-replicas compare during
	// anti-entropy.
	AE *antientropy.Node
	// Gossip, if set, answers membership pings and ping-reqs.
	Gossip *gossip.Node
	// Rebalance, if set, is the ring's rebalancer; status reports its
	// totals.
	Rebalance *rebalance.Rebalancer
	Log       *slog.Logger

	metricsOnce sync.Once
	metrics     *metrics
	ownership   ownershipCache
}

// Status is the body of GET /cluster/status.
type Status struct {
	Node         string           `json:"node"`
	Members      []string         `json:"members"`
	Config       replicate.Config `json:"config"`
	Store        store.Stats      `json:"store"`
	PrimaryTiles int              `json:"primaryTiles"` // tiles this node polls
	// RingVersion is this node's ring version (1 at start, one more per
	// membership change); Ownership was counted on that version.
	RingVersion uint64 `json:"ringVersion"`
	// Ownership is every ring member's tile counts as this node's ring
	// places them.
	Ownership map[string]TileShare `json:"ownership"`
	// Hints counts this node's hinted-handoff queue; absent when the node
	// keeps no hints.
	Hints *replicate.HintStats `json:"hints,omitempty"`
	// ReadRepair counts repair writes this node made as a read
	// coordinator; absent when read repair is off.
	ReadRepair *replicate.RepairStats `json:"readRepair,omitempty"`
	// AntiEntropy counts this node's Merkle-tree syncs with co-replicas;
	// absent when anti-entropy is not set up.
	AntiEntropy *antientropy.Stats `json:"antiEntropy,omitempty"`
	// Membership is this node's gossip view: every member's state and
	// incarnation. Absent when gossip is off.
	Membership []gossip.Member `json:"membership,omitempty"`
	Gossip     *gossip.Stats   `json:"gossip,omitempty"`
	// Rebalance totals the ring changes applied so far: tiles whose owner
	// set changed, records handed off, failed sends and records dropped
	// by nodes that lost a tile. Absent without a rebalancer.
	Rebalance *rebalance.Stats `json:"rebalance,omitempty"`
}

// route is one entry of the node's routing table.
type route struct {
	pattern string // ServeMux pattern: "METHOD /path"
	handler http.HandlerFunc
}

// routes is the node's routing table. api/openapi.yaml documents every
// entry; the contract test fails when the two disagree.
func (s *Server) routes() []route {
	return []route{
		{"PUT /events/{id}", s.putEvent},
		{"GET /events/{id}", s.getEvent},
		{"PUT /replica/events/{id}", s.putReplica},
		{"GET /replica/events/{id}", s.getReplica},
		{"GET /tiles/{tile}/events", s.tileEvents},
		{"GET /query", s.query},
		{"GET /replica/query", s.queryReplica},
		{"GET /metrics", s.metricsPage},
		{"GET /cluster/status", s.status},
		{"GET /merkle/{peer}", s.merkleRoot},
		{"GET /merkle/{peer}/children", s.merkleChildren},
		{"GET /merkle/{peer}/leaves", s.merkleLeaves},
		{"POST /gossip/ping", s.gossipPing},
		{"POST /gossip/ping-req", s.gossipPingReq},
	}
}

// Handler returns the routing table, wrapped so /metrics counts every
// request.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	for _, rt := range s.routes() {
		mux.HandleFunc(rt.pattern, rt.handler)
	}
	return s.count(mux)
}

func (s *Server) putEvent(w http.ResponseWriter, r *http.Request) {
	var ev ingest.Event
	raw, ok := decodeBody(w, r, &ev)
	if !ok {
		return
	}
	if missing := missingEventFields(raw); missing != "" {
		writeErr(w, http.StatusBadRequest, "event needs "+missing)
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
		s.fail(w, "write", err)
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
	rq, ok := s.readQuorum(w, r)
	if !ok {
		return
	}
	res, err := s.Coord.ReadQuorum(r.Context(), tile, r.PathValue("id"), rq)
	if err != nil {
		s.fail(w, "read", err)
		return
	}
	if !res.Found {
		writeJSON(w, http.StatusNotFound, res)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

// readQuorum parses the optional r query parameter; 0 means the node's R.
func (s *Server) readQuorum(w http.ResponseWriter, r *http.Request) (int, bool) {
	v := r.URL.Query().Get("r")
	if v == "" {
		return 0, true
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 || n > s.Coord.Config.N {
		writeErr(w, http.StatusBadRequest, fmt.Sprintf("r must be a read quorum from 1 to %d", s.Coord.Config.N))
		return 0, false
	}
	return n, true
}

// QueryResponse is the body of GET /query.
type QueryResponse struct {
	BBox   string   `json:"bbox"`
	MinMag *float64 `json:"minmag"` // null when the request set none
	Count  int      `json:"count"`
	replicate.QueryResult
}

// query answers GET /query?bbox=minLon,minLat,maxLon,maxLat&minmag=&r=
// with the events in the box, gathered from the owners of every tile it
// covers. minmag and r are optional.
func (s *Server) query(w http.ResponseWriter, r *http.Request) {
	b, ok := bboxParam(w, r)
	if !ok {
		return
	}
	var minMag *float64
	if v := r.URL.Query().Get("minmag"); v != "" {
		m, err := strconv.ParseFloat(v, 64)
		if err != nil || math.IsNaN(m) || math.IsInf(m, 0) {
			writeErr(w, http.StatusBadRequest, "minmag must be a number")
			return
		}
		minMag = &m
	}
	rq, ok := s.readQuorum(w, r)
	if !ok {
		return
	}
	res, err := s.Coord.Query(r.Context(), b, minMag, rq)
	if err != nil {
		s.fail(w, "query", err)
		return
	}
	writeJSON(w, http.StatusOK, QueryResponse{BBox: b.String(), MinMag: minMag, Count: len(res.Events), QueryResult: res})
}

// ReplicaQuery is the body of GET /replica/query: every record this node
// holds in the tiles the box covers, unfiltered.
type ReplicaQuery struct {
	Node    string         `json:"node"`
	Records []store.Record `json:"records"`
}

func (s *Server) queryReplica(w http.ResponseWriter, r *http.Request) {
	b, ok := bboxParam(w, r)
	if !ok {
		return
	}
	recs := s.Coord.Local.InTiles(b.TileSet())
	if recs == nil {
		recs = []store.Record{}
	}
	writeJSON(w, http.StatusOK, ReplicaQuery{Node: s.Coord.Self, Records: recs})
}

func bboxParam(w http.ResponseWriter, r *http.Request) (ingest.BBox, bool) {
	v := r.URL.Query().Get("bbox")
	if v == "" {
		writeErr(w, http.StatusBadRequest, "bbox query parameter is required (minLon,minLat,maxLon,maxLat)")
		return ingest.BBox{}, false
	}
	b, err := ingest.ParseBBox(v)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return ingest.BBox{}, false
	}
	return b, true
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
	version, shares := s.ownership.get(s.Coord.Ring, s.Coord.Config.N)
	members := make([]string, 0, len(shares))
	for m := range shares {
		members = append(members, m)
	}
	sort.Strings(members)
	st := Status{
		Node:         s.Coord.Self,
		Members:      members,
		Config:       s.Coord.Config,
		Store:        s.Coord.Local.Stats(),
		PrimaryTiles: shares[s.Coord.Self].Primary,
		RingVersion:  version,
		Ownership:    shares,
	}
	if s.Coord.Hints != nil {
		hs := s.Coord.Hints.Stats()
		st.Hints = &hs
	}
	if s.Coord.Repair != nil {
		rs := s.Coord.Repair.Stats()
		st.ReadRepair = &rs
	}
	if s.AE != nil {
		as := s.AE.Stats()
		st.AntiEntropy = &as
	}
	if s.Gossip != nil {
		st.Membership = s.Gossip.Members()
		gs := s.Gossip.Stats()
		st.Gossip = &gs
	}
	if s.Rebalance != nil {
		rs := s.Rebalance.Stats()
		st.Rebalance = &rs
	}
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) gossipPing(w http.ResponseWriter, r *http.Request) {
	if s.Gossip == nil {
		writeErr(w, http.StatusNotFound, "gossip is off")
		return
	}
	var m gossip.Message
	if !decode(w, r, &m) {
		return
	}
	writeJSON(w, http.StatusOK, s.Gossip.HandlePing(m))
}

// gossipPingReq pings ?target= for the sender. 504 when the target does not
// ack, so the sender can tell a silent target from a silent helper.
func (s *Server) gossipPingReq(w http.ResponseWriter, r *http.Request) {
	if s.Gossip == nil {
		writeErr(w, http.StatusNotFound, "gossip is off")
		return
	}
	target := r.URL.Query().Get("target")
	if target == "" {
		writeErr(w, http.StatusBadRequest, "target query parameter is required")
		return
	}
	var m gossip.Message
	if !decode(w, r, &m) {
		return
	}
	ack, err := s.Gossip.HandlePingReq(r.Context(), target, m)
	if err != nil {
		writeErr(w, http.StatusGatewayTimeout, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, ack)
}

// MerkleRoot is the body of GET /merkle/{peer}: this node's tree over the
// tiles it shares with peer.
type MerkleRoot struct {
	Node string `json:"node"`
	Peer string `json:"peer"`
	antientropy.TreeInfo
}

func (s *Server) merkleRoot(w http.ResponseWriter, r *http.Request) {
	if s.AE == nil {
		writeErr(w, http.StatusNotFound, "anti-entropy is off")
		return
	}
	peer := r.PathValue("peer")
	info, err := s.AE.ServeRoot(peer)
	if err != nil {
		s.aeFail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, MerkleRoot{Node: s.Coord.Self, Peer: peer, TreeInfo: info})
}

func (s *Server) merkleChildren(w http.ResponseWriter, r *http.Request) {
	if s.AE == nil {
		writeErr(w, http.StatusNotFound, "anti-entropy is off")
		return
	}
	level, err := strconv.Atoi(r.URL.Query().Get("level"))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "level must be an integer")
		return
	}
	idx, ok := indexes(w, r)
	if !ok {
		return
	}
	hashes, err := s.AE.ServeChildren(r.PathValue("peer"), level, idx)
	if err != nil {
		s.aeFail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"level": level - 1, "children": hashes})
}

func (s *Server) merkleLeaves(w http.ResponseWriter, r *http.Request) {
	if s.AE == nil {
		writeErr(w, http.StatusNotFound, "anti-entropy is off")
		return
	}
	idx, ok := indexes(w, r)
	if !ok {
		return
	}
	tiles, err := s.AE.ServeLeaves(r.PathValue("peer"), idx)
	if err != nil {
		s.aeFail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"leaves": tiles})
}

// indexes parses the comma-separated i query parameter.
func indexes(w http.ResponseWriter, r *http.Request) ([]int, bool) {
	raw := r.URL.Query().Get("i")
	if raw == "" {
		writeErr(w, http.StatusBadRequest, "i query parameter is required")
		return nil, false
	}
	parts := strings.Split(raw, ",")
	out := make([]int, len(parts))
	for k, p := range parts {
		n, err := strconv.Atoi(p)
		if err != nil {
			writeErr(w, http.StatusBadRequest, "i must be comma-separated integers")
			return nil, false
		}
		out[k] = n
	}
	return out, true
}

func (s *Server) aeFail(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, antientropy.ErrUnknownPeer):
		writeErr(w, http.StatusNotFound, err.Error())
	case errors.Is(err, antientropy.ErrBadNode):
		writeErr(w, http.StatusBadRequest, err.Error())
	default:
		writeErr(w, http.StatusInternalServerError, err.Error())
	}
}

// fail answers a client operation (op is read, write or query) that
// returned err.
func (s *Server) fail(w http.ResponseWriter, op string, err error) {
	if s.Log != nil {
		s.Log.Warn("request failed", "node", s.Coord.Self, "op", op, "err", err)
	}
	if errors.Is(err, replicate.ErrQuorum) {
		s.m().quorumFailure(op)
		writeErr(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	if errors.Is(err, replicate.ErrBadQuorum) {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeErr(w, http.StatusInternalServerError, err.Error())
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	_, ok := decodeBody(w, r, v)
	return ok
}

// decodeBody reads one JSON value from the request body into v and returns
// the raw bytes. Unknown fields, an empty body and anything but whitespace
// after the value are a 400.
func decodeBody(w http.ResponseWriter, r *http.Request, v any) ([]byte, bool) {
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "bad json: "+err.Error())
		return nil, false
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		writeErr(w, http.StatusBadRequest, "bad json: "+err.Error())
		return nil, false
	}
	if _, err := dec.Token(); err != io.EOF {
		writeErr(w, http.StatusBadRequest, "bad json: data after the first value")
		return nil, false
	}
	return raw, true
}

// missingEventFields names the event fields a client write must carry but
// that raw leaves out or sets to null. Decoding alone cannot tell, since a
// missing updated, time, lat or lon reads as 0: the write would be stored
// at 0,0 with LWW clock 0.
func missingEventFields(raw []byte) string {
	var present struct {
		Time    *json.RawMessage `json:"time"`
		Updated *json.RawMessage `json:"updated"`
		Lat     *json.RawMessage `json:"lat"`
		Lon     *json.RawMessage `json:"lon"`
	}
	if err := json.Unmarshal(raw, &present); err != nil {
		return "a JSON object body"
	}
	var missing []string
	for _, f := range []struct {
		name string
		v    *json.RawMessage
	}{{"time", present.Time}, {"updated", present.Updated}, {"lat", present.Lat}, {"lon", present.Lon}} {
		if f.v == nil {
			missing = append(missing, f.name)
		}
	}
	return strings.Join(missing, ", ")
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
