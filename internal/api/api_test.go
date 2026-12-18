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
