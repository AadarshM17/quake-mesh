package api

import (
	"bytes"
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/AadarshM17/quake-mesh/internal/antientropy"
	"github.com/AadarshM17/quake-mesh/internal/gossip"
	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/replicate"
	"github.com/AadarshM17/quake-mesh/internal/ring"
	"github.com/AadarshM17/quake-mesh/internal/store"
)

type testCluster struct {
	servers map[string]*httptest.Server
	stores  map[string]*store.Store
	client  *Client
	ring    *ring.Ring
}

func newTestCluster(t *testing.T, nodes ...string) *testCluster {
	t.Helper()
	tc := &testCluster{
		servers: map[string]*httptest.Server{},
		stores:  map[string]*store.Store{},
		client:  NewClient(nil, nil),
		ring:    ring.New(64, nodes...),
	}
	for _, n := range nodes {
		st := store.New()
		coord := &replicate.Coordinator{Self: n, Ring: tc.ring, Local: st, Transport: tc.client, Config: replicate.DefaultConfig}
		srv := httptest.NewServer((&Server{Coord: coord}).Handler())
		t.Cleanup(srv.Close)
		tc.servers[n], tc.stores[n] = srv, st
		tc.client.SetPeer(n, srv.URL)
	}
	return tc
}

// noto is the M7.5 event of 1 January 2024 as it appears in the committed
// extract.
func noto() ingest.Event {
	m := 7.5
	return ingest.Event{ID: "us6000m0xl", IDs: []string{"at00s6kml3", "pt24001001", "us6000m0xl"},
		Time: 1704093009476, Updated: 1797381415675, Mag: &m, MagType: "mww",
		Lat: 37.4874, Lon: 137.271, DepthKm: 10, Place: "2024 Noto Peninsula, Japan Earthquake"}
}

func TestWriteThenReadThroughDifferentNodes(t *testing.T) {
	tc := newTestCluster(t, "n1", "n2", "n3", "n4", "n5")
	ctx := context.Background()
	ev := noto()
	wr, err := tc.client.WriteEvent(ctx, tc.servers["n1"].URL, ev)
	if err != nil {
		t.Fatal(err)
	}
	if wr.Acks < 2 || len(wr.Replicas) != 3 {
		t.Fatalf("write result %+v", wr)
	}
	rr, err := tc.client.ReadEvent(ctx, tc.servers["n4"].URL, "37_137", ev.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !rr.Found || rr.Record.Event.Updated != ev.Updated || rr.Record.Origin != "n1" {
		t.Fatalf("read result %+v", rr)
	}
	if rr.Record.Event.Tile != "37_137" {
		t.Fatalf("server did not compute the tile: %q", rr.Record.Event.Tile)
	}
}

func TestReadMissingEvent(t *testing.T) {
	tc := newTestCluster(t, "n1", "n2", "n3")
	rr, err := tc.client.ReadEvent(context.Background(), tc.servers["n1"].URL, "0_0", "nope")
	if err != nil || rr.Found || rr.Replies != 2 {
		t.Fatalf("rr=%+v err=%v", rr, err)
	}
}

func TestBadRequests(t *testing.T) {
	tc := newTestCluster(t, "n1", "n2", "n3")
	base := tc.servers["n1"].URL
	cases := []struct {
		method, path, body string
		want               int
	}{
		{"PUT", "/events/a", `{"id":"b","lat":1,"lon":1}`, 400},  // id mismatch
		{"PUT", "/events/a", `{"id":"a","lat":91,"lon":1}`, 400}, // out of range
		{"PUT", "/events/a", `{"id":"a","colour":"red"}`, 400},   // unknown field
		{"PUT", "/events/a", `{`, 400},
		{"GET", "/events/a", ``, 400}, // tile missing
		{"GET", "/events/a?tile=0_0&r=0", ``, 400},
		{"GET", "/events/a?tile=0_0&r=4", ``, 400}, // more than N
		{"GET", "/events/a?tile=0_0&r=two", ``, 400},
		{"PUT", "/replica/events/a", `{"event":{"id":"b"}}`, 400},
		{"GET", "/replica/events/a", ``, 404},
		{"DELETE", "/events/a", ``, 405},
	}
	for _, c := range cases {
		req, _ := http.NewRequest(c.method, base+c.path, strings.NewReader(c.body))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != c.want {
			t.Errorf("%s %s %s: status %d, want %d", c.method, c.path, c.body, resp.StatusCode, c.want)
		}
	}
}

func TestWriteFailsWithoutQuorum(t *testing.T) {
	tc := newTestCluster(t, "n1", "n2", "n3")
	tc.servers["n2"].Close()
	tc.servers["n3"].Close()
	_, err := tc.client.WriteEvent(context.Background(), tc.servers["n1"].URL, noto())
	if err == nil || !strings.Contains(err.Error(), "503") || !strings.Contains(err.Error(), "quorum not reached") {
		t.Fatalf("err = %v", err)
	}
}

func TestStatusAndTileEvents(t *testing.T) {
	tc := newTestCluster(t, "n1", "n2", "n3", "n4", "n5")
	ctx := context.Background()
	wr, err := tc.client.WriteEvent(ctx, tc.servers["n2"].URL, noto())
	if err != nil {
		t.Fatal(err)
	}
	total := 0
	for _, n := range []string{"n1", "n2", "n3", "n4", "n5"} {
		st, err := tc.client.Status(ctx, tc.servers[n].URL)
		if err != nil {
			t.Fatal(err)
		}
		if st.Node != n || len(st.Members) != 5 {
			t.Fatalf("status %+v", st)
		}
		total += st.PrimaryTiles
	}
	if total != 64800 {
		t.Fatalf("primary tiles sum to %d, want 64800", total)
	}
	// The tile route answers from the receiving node's local store.
	resp, err := http.Get(tc.servers[wr.Replicas[0]].URL + "/tiles/37_137/events")
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	buf.ReadFrom(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || !strings.Contains(buf.String(), `"tile":"37_137"`) {
		t.Fatalf("tile listing %d %s", resp.StatusCode, buf.String())
	}
}

// Sequential requests from one client must reuse one keep-alive connection.
func TestClientReusesConnections(t *testing.T) {
	tc := newTestCluster(t, "n1")
	var mu sync.Mutex
	conns := 0
	srv := httptest.NewUnstartedServer(tc.servers["n1"].Config.Handler)
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			mu.Lock()
			conns++
			mu.Unlock()
		}
	}
	srv.Start()
	defer srv.Close()
	c := NewClient(&http.Client{}, map[string]string{"n1": srv.URL})
	ev := noto()
	ev.Tile = "37_137"
	for i := 0; i < 50; i++ {
		// PutReplica ignores the response body, GetReplica decodes it;
		// both must leave the connection reusable.
		if err := c.PutReplica(context.Background(), "n1", store.Record{Event: ev, Origin: "n1"}); err != nil {
			t.Fatal(err)
		}
		if _, ok, err := c.GetReplica(context.Background(), "n1", ev.ID); err != nil || !ok {
			t.Fatalf("get replica: ok=%v err=%v", ok, err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if conns != 1 {
		t.Fatalf("opened %d connections for 100 sequential requests, want 1", conns)
	}
}

func TestMerkleRoutes(t *testing.T) {
	rg := ring.New(64, "n1", "n2", "n3")
	st := store.New()
	coord := &replicate.Coordinator{Self: "n1", Ring: rg, Local: st, Transport: NewClient(nil, nil), Config: replicate.DefaultConfig}
	ae := &antientropy.Node{Self: "n1", Ring: rg, N: 3, Local: st}
	srv := httptest.NewServer((&Server{Coord: coord, AE: ae}).Handler())
	t.Cleanup(srv.Close)
	off := httptest.NewServer((&Server{Coord: coord}).Handler())
	t.Cleanup(off.Close)
	c := NewClient(nil, map[string]string{"n1": srv.URL, "off": off.URL})
	ctx := context.Background()

	ev := noto()
	ev.Tile = ingest.TileOf(ev.Lat, ev.Lon)
	st.Put(store.Record{Event: ev, Origin: "n1"})
	info, err := c.Root(ctx, "n1", "n2")
	if err != nil {
		t.Fatal(err)
	}
	// With N=3 on three nodes every tile is shared.
	if info.Leaves != 64800 || info.Height != 4 || info.Root == 0 || info.Root != ae.Tree("n2").Root() {
		t.Fatalf("root %+v", info)
	}
	kids, err := c.Children(ctx, "n1", "n2", 4, []int{0})
	if err != nil || len(kids) != 1 || len(kids[0]) != 16 {
		t.Fatalf("children %v %v", kids, err)
	}
	leaf := -1
	for i, tl := range ae.SharedTiles("n2") {
		if tl == ev.Tile {
			leaf = i
		}
	}
	leaves, err := c.Leaves(ctx, "n1", "n2", []int{leaf, 0})
	if err != nil || len(leaves) != 2 || leaves[0].Tile != ev.Tile || len(leaves[0].Digests) != 1 ||
		leaves[0].Digests[0] != (antientropy.Digest{ID: ev.ID, Updated: ev.Updated, Origin: "n1"}) || len(leaves[1].Digests) != 0 {
		t.Fatalf("leaves %+v %v", leaves, err)
	}

	st2, err := c.Status(ctx, srv.URL)
	if err != nil || st2.AntiEntropy == nil {
		t.Fatalf("status has no antiEntropy section: %+v %v", st2, err)
	}

	for _, tc := range []struct {
		url  string
		code int
	}{
		{"/merkle/n9", http.StatusNotFound},
		{"/merkle/n2/children?level=0&i=0", http.StatusBadRequest},
		{"/merkle/n2/children?level=4&i=1", http.StatusBadRequest},
		{"/merkle/n2/children?level=x&i=0", http.StatusBadRequest},
		{"/merkle/n2/leaves", http.StatusBadRequest},
		{"/merkle/n2/leaves?i=64800", http.StatusBadRequest},
		{"/merkle/n2/leaves?i=a", http.StatusBadRequest},
	} {
		resp, err := http.Get(srv.URL + tc.url)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != tc.code {
			t.Errorf("GET %s: %d, want %d", tc.url, resp.StatusCode, tc.code)
		}
	}
	if _, err := c.Root(ctx, "off", "n2"); err == nil || !strings.Contains(err.Error(), "404") {
		t.Fatalf("anti-entropy off: %v", err)
	}
}

func TestGossipRoutes(t *testing.T) {
	ids := []string{"n1", "n2", "n3"}
	client := NewClient(nil, nil)
	urls := map[string]string{}
	nodes := map[string]*gossip.Node{}
	for _, id := range ids {
		coord := &replicate.Coordinator{Self: id, Ring: ring.New(64, ids...), Local: store.New(), Transport: client, Config: replicate.DefaultConfig}
		g := gossip.New(id, ids, client, gossip.Config{Seed: 1})
		srv := httptest.NewServer((&Server{Coord: coord, Gossip: g}).Handler())
		t.Cleanup(srv.Close)
		client.SetPeer(id, srv.URL)
		urls[id], nodes[id] = srv.URL, g
	}
	ctx := context.Background()

	// A ping that says n2 is suspect makes n2 refute in its ack.
	ack, err := client.Ping(ctx, "n2", gossip.Message{From: "n1", Members: []gossip.Member{{ID: "n2", State: gossip.Suspect}}})
	if err != nil {
		t.Fatal(err)
	}
	if ack.From != "n2" || len(ack.Members) != 3 || ack.Members[1] != (gossip.Member{ID: "n2", State: gossip.Alive, Incarnation: 1}) {
		t.Fatalf("ack %+v", ack)
	}
	// n1 asks n3 to ping n2 for it; n3 learns n2's new incarnation on the way.
	if _, err := client.PingReq(ctx, "n3", "n2", gossip.Message{From: "n1"}); err != nil {
		t.Fatal(err)
	}
	if m, _ := nodes["n3"].Member("n2"); m.Incarnation != 1 {
		t.Fatalf("n3 sees n2 as %+v", m)
	}
	// A target that does not answer is a 504 from the helper.
	srv := httptest.NewServer(http.NotFoundHandler())
	srv.Close()
	client.SetPeer("gone", srv.URL)
	if _, err := client.PingReq(ctx, "n3", "gone", gossip.Message{From: "n1"}); err == nil || !strings.Contains(err.Error(), "504") {
		t.Fatalf("ping-req to a closed target: %v", err)
	}
	resp, err := http.Post(urls["n1"]+"/gossip/ping-req", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("ping-req without target: %d", resp.StatusCode)
	}
	resp, err = http.Post(urls["n1"]+"/gossip/ping", "application/json", strings.NewReader(`{"members":[{"id":"n2","state":"gone"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("ping with a bad state: %d", resp.StatusCode)
	}

	// One round on each node, then /cluster/status shows the view.
	for _, id := range ids {
		nodes[id].Tick(ctx)
	}
	st, err := client.Status(ctx, urls["n1"])
	if err != nil {
		t.Fatal(err)
	}
	if len(st.Membership) != 3 || st.Membership[1].Incarnation != 1 || st.Gossip == nil || st.Gossip.Rounds != 1 || st.Gossip.Acks != 1 {
		t.Fatalf("status membership %+v gossip %+v", st.Membership, st.Gossip)
	}
}

func TestGossipOffIs404(t *testing.T) {
	tc := newTestCluster(t, "n1")
	resp, err := http.Post(tc.servers["n1"].URL+"/gossip/ping", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("got %d", resp.StatusCode)
	}
	st, err := tc.client.Status(context.Background(), tc.servers["n1"].URL)
	if err != nil {
		t.Fatal(err)
	}
	if st.Membership != nil || st.Gossip != nil {
		t.Fatalf("gossip section without gossip: %+v", st)
	}
}

// The r query parameter sets the read quorum of one GET: with two of three
// replicas down, R=1 still answers and R=2 gets 503.
func TestReadQuorumParameter(t *testing.T) {
	tc := newTestCluster(t, "n1", "n2", "n3")
	ctx := context.Background()
	ev := noto()
	if _, err := tc.client.WriteEvent(ctx, tc.servers["n1"].URL, ev); err != nil {
		t.Fatal(err)
	}
	rr, err := tc.client.ReadEventQuorum(ctx, tc.servers["n1"].URL, "37_137", ev.ID, 3)
	if err != nil || !rr.Found || rr.Replies != 3 {
		t.Fatalf("R=3: rr=%+v err=%v", rr, err)
	}
	tc.servers["n2"].Close()
	tc.servers["n3"].Close()
	rr, err = tc.client.ReadEventQuorum(ctx, tc.servers["n1"].URL, "37_137", ev.ID, 1)
	if err != nil || !rr.Found || rr.Replies != 1 {
		t.Fatalf("R=1: rr=%+v err=%v", rr, err)
	}
	if _, err := tc.client.ReadEventQuorum(ctx, tc.servers["n1"].URL, "37_137", ev.ID, 2); err == nil || !strings.Contains(err.Error(), "503") {
		t.Fatalf("R=2: err = %v, want 503", err)
	}
}
