package replicate

import (
	"context"
	"errors"
	"testing"

	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/store"
)

func (m *memNet) QueryReplica(_ context.Context, n string, b ingest.BBox) ([]store.Record, error) {
	if m.isDown(n) {
		return nil, errDown
	}
	return m.stores[n].InTiles(b.TileSet()), nil
}

func quake(id string, lat, lon, mag float64, updated int64) store.Record {
	return store.Record{Event: ingest.Event{ID: id, IDs: []string{id}, Lat: lat, Lon: lon, Mag: &mag,
		Time: updated, Updated: updated, Tile: ingest.TileOf(lat, lon)}, Origin: "n1"}
}

func ids(evs []ingest.Event) []string {
	out := []string{}
	for _, e := range evs {
		out = append(out, e.ID)
	}
	return out
}

// A replica that missed a revision still holds the old magnitude. The
// coordinator merges before it filters, so the old copy does not match a
// minimum the newest revision is below.
func TestQueryFiltersAfterMerge(t *testing.T) {
	c := newCluster(DefaultConfig, "n1", "n2", "n3", "n4", "n5")
	ctx := context.Background()
	co := c.coords["n1"]
	for _, r := range []store.Record{quake("a", -23.1, 179.9, 5.0, 10), quake("b", -23.9, -179.7, 4.8, 20), quake("c", -23, 0, 6, 30)} {
		if _, err := co.Write(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	// "a" is revised down to M4.2; only its first owner hears about it.
	rev := quake("a", -23.1, 179.9, 4.2, 40)
	owners := c.ring.Owners(string(rev.Event.Tile), 3)
	c.net.stores[owners[0]].Put(rev)

	b := ingest.BBox{MinLon: 179, MinLat: -30, MaxLon: -179, MaxLat: -20}
	min := 4.5
	res, err := co.Query(ctx, b, &min, 3)
	if err != nil {
		t.Fatal(err)
	}
	if got := ids(res.Events); len(got) != 1 || got[0] != "b" {
		t.Fatalf("minmag 4.5 got %v, want [b]", got)
	}
	if res.Tiles != 33 || res.Replies != len(res.Nodes) {
		t.Fatalf("result %+v", res)
	}
	res, err = co.Query(ctx, b, nil, 3)
	if err != nil {
		t.Fatal(err)
	}
	if got := ids(res.Events); len(got) != 2 || got[0] != "a" || got[1] != "b" || *res.Events[0].Mag != 4.2 {
		t.Fatalf("no minmag got %v (newest first by origin time, a at M4.2)", got)
	}
}

func TestQueryNeedsQuorumPerTile(t *testing.T) {
	c := newCluster(DefaultConfig, "n1", "n2", "n3")
	ctx := context.Background()
	b := ingest.BBox{MinLon: 137, MinLat: 37, MaxLon: 137.5, MaxLat: 37.5}
	c.net.setDown(true, "n2", "n3")
	if _, err := c.coords["n1"].Query(ctx, b, nil, 2); !errors.Is(err, ErrQuorum) {
		t.Fatalf("R=2 with 2 of 3 down: err = %v, want ErrQuorum", err)
	}
	res, err := c.coords["n1"].Query(ctx, b, nil, 1)
	if err != nil || res.Replies != 1 || len(res.Nodes) != 3 {
		t.Fatalf("R=1: res=%+v err=%v", res, err)
	}
	if _, err := c.coords["n1"].Query(ctx, b, nil, 4); !errors.Is(err, ErrBadQuorum) {
		t.Fatalf("R=4: err = %v, want ErrBadQuorum", err)
	}
}

type putGetOnly struct{ Transport }

func TestQueryNeedsTileQuerier(t *testing.T) {
	c := newCluster(DefaultConfig, "n1", "n2", "n3")
	co := c.coords["n1"]
	co.Transport = putGetOnly{c.net}
	_, err := co.Query(context.Background(), ingest.BBox{MinLon: 0, MinLat: 0, MaxLon: 1, MaxLat: 1}, nil, 0)
	if !errors.Is(err, ErrNoTileQuery) {
		t.Fatalf("err = %v, want ErrNoTileQuery", err)
	}
}
