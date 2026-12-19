package replicate

import (
	"context"
	"testing"
	"time"

	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/ring"
	"github.com/AadarshM17/quake-mesh/internal/store"
)

// slowNet acknowledges puts to every node except slow, whose put waits for
// release.
type slowNet struct {
	slow    string
	release chan struct{}
}

func (s *slowNet) PutReplica(ctx context.Context, node string, _ store.Record) error {
	if node == s.slow {
		select {
		case <-s.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (s *slowNet) GetReplica(context.Context, string, string) (store.Record, bool, error) {
	return store.Record{}, false, nil
}

// A ring change must wait for the put that is still running after the
// write returned with W acks.
func TestGateWaitsForBackgroundPuts(t *testing.T) {
	rg := ring.New(64, "n1", "n2", "n3")
	tile := ingest.Tile("19_-156")
	owners := rg.Owners(string(tile), 3)
	coordinator, slow := owners[0], owners[2]
	net := &slowNet{slow: slow, release: make(chan struct{})}
	g := &Gate{}
	c := &Coordinator{Self: coordinator, Ring: rg, Local: store.New(), Transport: net,
		Config: Config{N: 3, W: 2, R: 2, Timeout: 5 * time.Second}, Gate: g}
	res, err := c.Write(context.Background(), store.Record{Event: ingest.Event{ID: "e1", Tile: tile, Updated: 1}, Origin: coordinator})
	if err != nil || res.Acks != 2 {
		t.Fatalf("write: %+v %v", res, err)
	}
	changed := make(chan struct{})
	go func() {
		g.Change(func() {})
		close(changed)
	}()
	select {
	case <-changed:
		t.Fatal("ring change ran while a put of an earlier write was in flight")
	case <-time.After(50 * time.Millisecond):
	}
	close(net.release)
	select {
	case <-changed:
	case <-time.After(2 * time.Second):
		t.Fatal("ring change never ran after the put finished")
	}
	// A nil gate costs nothing and never blocks.
	c.Gate = nil
	if _, err := c.Write(context.Background(), store.Record{Event: ingest.Event{ID: "e2", Tile: tile, Updated: 1}, Origin: coordinator}); err != nil {
		t.Fatal(err)
	}
}
