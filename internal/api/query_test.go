package api

import (
	"context"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/replay"
	"github.com/AadarshM17/quake-mesh/internal/replicate"
)

const extract = "../../testdata/usgs_2024-01_m2.5_first1000.geojson"

// loadExtract writes the committed 1,000-event extract into a five-node
// cluster through quorum writes, each through its tile's primary.
func loadExtract(t *testing.T) *testCluster {
	t.Helper()
	evs, skips, err := replay.Load(extract)
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 1000 || len(skips) != 0 {
		t.Fatalf("extract parsed into %d events and %d skips", len(evs), len(skips))
	}
	tc := newTestCluster(t, "n1", "n2", "n3", "n4", "n5")
	rep := replay.Run(context.Background(), evs, tc.ring, 8, func(ctx context.Context, node string, ev ingest.Event) error {
		_, err := tc.client.WriteEvent(ctx, tc.servers[node].URL, ev)
		return err
	})
	if rep.Failed != 0 {
		t.Fatalf("%d writes failed, first: %v", rep.Failed, rep.Errors[0])
	}
	return tc
}

func eventIDs(evs []ingest.Event) []string {
	out := []string{}
	for _, e := range evs {
		out = append(out, e.ID)
	}
	return out
}

func mag(m float64) *float64 { return &m }

// The expected lists were worked out from the raw GeoJSON, not from this
// code: every feature whose coordinates fall in the box (edges included,
// lon >= minLon or lon <= maxLon when the box wraps) with mag >= minmag,
// newest origin time first.
func TestQueryOnExtract(t *testing.T) {
	tc := loadExtract(t)
	cases := []struct {
		name   string
		bbox   string
		minMag *float64
		tiles  int
		want   []string
	}{
		{"Noto Peninsula, M6+", "136,36,138,38", mag(6), 9,
			[]string{"us6000m0xm", "us6000m0xl"}},
		{"Fiji and Tonga across the antimeridian, M4.3+", "179,-30,-179,-20", mag(4.3), 33,
			[]string{"us6000m3wz", "us7000lt88", "us6000m4rm", "us6000m4rd", "us6000m35e",
				"us6000m21v", "us6000m1mb", "us6000m3au", "us6000m0x8", "us6000m0wc"}},
		{"same box, no minimum", "179,-30,-179,-20", nil, 33,
			[]string{"us6000m3wz", "us7000lt88", "us6000m4rm", "us6000m4rd", "us6000m35e",
				"us6000m4gi", "us6000m21v", "us6000m1mb", "us6000m3b5", "us6000m3au",
				"us6000m3al", "us6000m0x8", "us6000m0wc"}},
		{"Aleutians across the antimeridian, M3+", "179,50,-179,52", mag(3), 9,
			[]string{"us7000lynt", "us6000m3f3", "us7000luc5", "us7000lts6"}},
		{"whole globe, M6+", "-180,-90,180,90", mag(6), 64800,
			[]string{"us6000m31m", "us6000m2jp", "us6000m0xm", "us6000m0xl"}},
	}
	for i, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			b, err := ingest.ParseBBox(c.bbox)
			if err != nil {
				t.Fatal(err)
			}
			// Any node can coordinate; rotate through them.
			via := []string{"n1", "n2", "n3", "n4", "n5"}[i%5]
			res, err := tc.client.Query(context.Background(), tc.servers[via].URL, b, c.minMag)
			if err != nil {
				t.Fatal(err)
			}
			if got := eventIDs(res.Events); !reflect.DeepEqual(got, c.want) {
				t.Fatalf("got %v\nwant %v", got, c.want)
			}
			if res.Count != len(c.want) || res.Tiles != c.tiles || res.BBox != c.bbox || res.Replies != len(res.Nodes) {
				t.Fatalf("count %d tiles %d bbox %q replies %d of %v", res.Count, res.Tiles, res.BBox, res.Replies, res.Nodes)
			}
			for _, e := range res.Events {
				if !b.Contains(e.Lat, e.Lon) {
					t.Fatalf("%s at (%v, %v) is outside the box", e.ID, e.Lat, e.Lon)
				}
			}
		})
	}
	// Written the other way round, 179 to -179 no longer wraps: it is the
	// 358-degree band between the two, which the raw GeoJSON puts 23
	// M3+ events in, none of them the four above.
	res, err := tc.client.Query(context.Background(), tc.servers["n1"].URL, ingest.BBox{MinLon: -179, MinLat: 50, MaxLon: 179, MaxLat: 52}, mag(3))
	if err != nil {
		t.Fatal(err)
	}
	if res.Count != 23 {
		t.Fatalf("-179,50,179,52 M3+ returned %d events, want 23", res.Count)
	}
	for _, id := range eventIDs(res.Events) {
		switch id {
		case "us7000lynt", "us6000m3f3", "us7000luc5", "us7000lts6":
			t.Fatalf("%s is across the antimeridian, outside -179..179", id)
		}
	}
}

func TestQueryBadRequests(t *testing.T) {
	tc := newTestCluster(t, "n1")
	base := tc.servers["n1"].URL
	for _, q := range []string{"", "?bbox=1,2,3", "?bbox=0,0,1,1&minmag=big", "?bbox=0,10,1,5",
		"?bbox=0,0,200,1", "?bbox=0,0,1,1&r=0", "?bbox=0,0,1,1&r=4", "?bbox=0,0,1,1&minmag=NaN"} {
		resp, err := http.Get(base + "/query" + q)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("/query%s: %d, want 400", q, resp.StatusCode)
		}
	}
	// An empty box result is an empty list, not null. One node can only
	// give R=1.
	resp, err := http.Get(base + "/query?bbox=0,0,1,1&r=1")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || !strings.Contains(string(body), `"events":[]`) || !strings.Contains(string(body), `"minmag":null`) {
		t.Fatalf("empty query: %d %s", resp.StatusCode, body)
	}
}

// /metrics counts requests by route and code, quorum failures by
// operation, and the coordinator's hint and read-repair counters.
func TestMetrics(t *testing.T) {
	tc := newTestCluster(t, "n1", "n2", "n3")
	srv := tc.servers["n1"]
	s := &Server{Coord: &replicate.Coordinator{Self: "n1", Ring: tc.ring, Local: tc.stores["n1"], Transport: tc.client,
		Config: replicate.DefaultConfig, Hints: replicate.NewHints(0), Repair: replicate.NewReadRepair()}}
	srv.Config.Handler = s.Handler()
	ctx := context.Background()
	tc.servers["n3"].Close()

	// A write with n3 down: acked by n1 and n2, one hint for n3.
	if _, err := tc.client.WriteEvent(ctx, srv.URL, noto()); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(2 * time.Second); s.Coord.Hints.Stats().Stored == 0; {
		if time.Now().After(deadline) {
			t.Fatal("no hint for n3")
		}
		time.Sleep(5 * time.Millisecond)
	}
	// n2 loses its copy; an R=2 read answers from n1 and repairs n2.
	tc.stores["n2"].Reset()
	if rr, err := tc.client.ReadEvent(ctx, srv.URL, "37_137", "us6000m0xl"); err != nil || !rr.Found {
		t.Fatalf("read: %+v %v", rr, err)
	}
	s.Coord.Repair.Wait()
	// R=3 cannot be met with n3 down, for a read or a query.
	if _, err := tc.client.ReadEventQuorum(ctx, srv.URL, "37_137", "us6000m0xl", 3); err == nil {
		t.Fatal("R=3 read succeeded with n3 down")
	}
	get := func(path string) string {
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.Status + " " + resp.Header.Get("Content-Type") + "\n" + string(b)
	}
	if out := get("/query?bbox=137,37,137.5,37.5&r=3"); !strings.HasPrefix(out, "503") {
		t.Fatalf("R=3 query: %s", out)
	}
	if out := get("/query?bbox=137,37,137.5,37.5&minmag=7"); !strings.HasPrefix(out, "200") || !strings.Contains(out, `"count":1`) {
		t.Fatalf("R=2 query: %s", out)
	}
	get("/query?bbox=nope")
	get("/no/such/route")

	out := get("/metrics")
	if !strings.HasPrefix(out, "200 OK text/plain; version=0.0.4") {
		t.Fatalf("metrics status line: %s", out)
	}
	for _, line := range []string{
		`quakemesh_http_requests_total{node="n1",route="PUT /events/{id}",code="200"} 1`,
		`quakemesh_http_requests_total{node="n1",route="GET /events/{id}",code="200"} 1`,
		`quakemesh_http_requests_total{node="n1",route="GET /events/{id}",code="503"} 1`,
		`quakemesh_http_requests_total{node="n1",route="GET /query",code="200"} 1`,
		`quakemesh_http_requests_total{node="n1",route="GET /query",code="400"} 1`,
		`quakemesh_http_requests_total{node="n1",route="GET /query",code="503"} 1`,
		`quakemesh_http_requests_total{node="n1",route="unmatched",code="404"} 1`,
		`quakemesh_quorum_failures_total{node="n1",op="read"} 1`,
		`quakemesh_quorum_failures_total{node="n1",op="write"} 0`,
		`quakemesh_quorum_failures_total{node="n1",op="query"} 1`,
		`quakemesh_hints_pending{node="n1"} 1`,
		`quakemesh_hints_stored_total{node="n1"} 1`,
		`quakemesh_hints_delivered_total{node="n1"} 0`,
		`quakemesh_hints_dropped_total{node="n1"} 0`,
		`quakemesh_read_repair_reads_total{node="n1"} 1`,
		`quakemesh_read_repair_writes_total{node="n1"} 1`,
		`quakemesh_read_repair_failed_total{node="n1"} 0`,
		"# TYPE quakemesh_hints_pending gauge",
	} {
		if !strings.Contains(out, line+"\n") {
			t.Errorf("metrics lack %s", line)
		}
	}
	if strings.Contains(out, `route="GET /metrics"`) {
		t.Error("a scrape counted itself before it finished")
	}
	if t.Failed() {
		t.Log(out)
	}
	// The next scrape includes the first one.
	if out := get("/metrics"); !strings.Contains(out, `quakemesh_http_requests_total{node="n1",route="GET /metrics",code="200"} 1`+"\n") {
		t.Fatalf("second scrape:\n%s", out)
	}
}

// Without hints or read repair, /metrics leaves their sections out.
func TestMetricsWithoutHintsOrRepair(t *testing.T) {
	tc := newTestCluster(t, "n1")
	resp, err := http.Get(tc.servers["n1"].URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if strings.Contains(string(b), "hints") || strings.Contains(string(b), "read_repair") ||
		!strings.Contains(string(b), `quakemesh_quorum_failures_total{node="n1",op="write"} 0`) {
		t.Fatalf("metrics:\n%s", b)
	}
}
