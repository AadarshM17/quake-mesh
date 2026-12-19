package replicate

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/ring"
	"github.com/AadarshM17/quake-mesh/internal/store"
)

// memNet is an in-memory transport over per-node stores with nodes that can
// be marked down.
type memNet struct {
	mu     sync.Mutex
	stores map[string]*store.Store
	down   map[string]bool
	// refused counts PutReplica calls rejected because the node was down.
	refused map[string]int
}

var errDown = errors.New("node down")

func (m *memNet) isDown(n string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.down[n]
}

func (m *memNet) setDown(down bool, nodes ...string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, n := range nodes {
		m.down[n] = down
	}
}

func (m *memNet) PutReplica(_ context.Context, n string, r store.Record) error {
	m.mu.Lock()
	if m.down[n] {
		m.refused[n]++
		m.mu.Unlock()
		return errDown
	}
	m.mu.Unlock()
	m.stores[n].Put(r)
	return nil
}

func (m *memNet) GetReplica(_ context.Context, n, id string) (store.Record, bool, error) {
	if m.isDown(n) {
		return store.Record{}, false, errDown
	}
	r, ok := m.stores[n].Get(id)
	return r, ok, nil
}

type cluster struct {
	net    *memNet
	ring   *ring.Ring
	coords map[string]*Coordinator
}

func newCluster(cfg Config, nodes ...string) *cluster {
	net := &memNet{stores: map[string]*store.Store{}, down: map[string]bool{}, refused: map[string]int{}}
	rg := ring.New(64, nodes...)
	c := &cluster{net: net, ring: rg, coords: map[string]*Coordinator{}}
	for _, n := range nodes {
		net.stores[n] = store.New()
		c.coords[n] = &Coordinator{Self: n, Ring: rg, Local: net.stores[n], Transport: net, Config: cfg}
	}
	return c
}

func rec(id string, tile ingest.Tile, updated int64) store.Record {
	return store.Record{Event: ingest.Event{ID: id, IDs: []string{id}, Tile: tile, Updated: updated}, Origin: "n1"}
}

func TestConfigValidate(t *testing.T) {
	for _, bad := range []Config{{N: 3, W: 4, R: 1}, {N: 3, W: 0, R: 1}, {N: 0, W: 1, R: 1}, {N: 2, W: 1, R: 3}} {
		if bad.Validate() == nil {
			t.Errorf("%+v accepted", bad)
		}
	}
	if DefaultConfig.Validate() != nil {
		t.Fatal("default config rejected")
	}
}

// waitAll waits until every owner of tile holds id at version updated.
func waitAll(t *testing.T, c *cluster, tile ingest.Tile, id string, updated int64) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for _, n := range c.ring.Owners(string(tile), 3) {
		for {
			r, ok := c.net.stores[n].Get(id)
			if ok && r.Event.Updated == updated {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s never got %s@%d", n, id, updated)
			}
			time.Sleep(time.Millisecond)
		}
	}
}

// waitRefused waits until node has refused want puts while down. Write
// returns after W acks, so its put to a down owner may still be in flight;
// a test that brings the owner back before that put is refused lets the
// write land after all.
func waitRefused(t *testing.T, c *cluster, node string, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		c.net.mu.Lock()
		got := c.net.refused[node]
		c.net.mu.Unlock()
		if got >= want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s refused %d puts, want %d", node, got, want)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestWriteReachesAllOwners(t *testing.T) {
	c := newCluster(DefaultConfig, "n1", "n2", "n3", "n4", "n5")
	r := rec("us1", "37_137", 100)
	res, err := c.coords["n1"].Write(context.Background(), r)
	if err != nil {
		t.Fatal(err)
	}
	if res.Acks < 2 || len(res.Replicas) != 3 {
		t.Fatalf("result %+v", res)
	}
	waitAll(t, c, "37_137", "us1", 100)
	// nodes outside the replica set hold nothing
	owners := map[string]bool{}
	for _, n := range res.Replicas {
		owners[n] = true
	}
	for n, s := range c.net.stores {
		if !owners[n] && s.Stats().Events != 0 {
			t.Fatalf("non-owner %s stored the event", n)
		}
	}
}

func TestWriteToleratesOneDownReplica(t *testing.T) {
	c := newCluster(DefaultConfig, "n1", "n2", "n3", "n4", "n5")
	owners := c.ring.Owners("37_137", 3)
	c.net.setDown(true, owners[2])
	if _, err := c.coords[owners[0]].Write(context.Background(), rec("us1", "37_137", 1)); err != nil {
		t.Fatalf("W=2 with one replica down: %v", err)
	}
	c.net.setDown(true, owners[1])
	_, err := c.coords[owners[0]].Write(context.Background(), rec("us1", "37_137", 2))
	if !errors.Is(err, ErrQuorum) {
		t.Fatalf("W=2 with two replicas down: err = %v, want ErrQuorum", err)
	}
}

// One replica holds a stale version; R=2 out of 3 must still see the newest
// because the write was acknowledged by two replicas (W+R > N).
func TestQuorumReadSeesAcknowledgedWrite(t *testing.T) {
	c := newCluster(DefaultConfig, "n1", "n2", "n3", "n4", "n5")
	tile := ingest.Tile("37_137")
	owners := c.ring.Owners(string(tile), 3)
	ctx := context.Background()
	if _, err := c.coords["n1"].Write(ctx, rec("us1", tile, 1)); err != nil {
		t.Fatal(err)
	}
	waitAll(t, c, tile, "us1", 1)
	// The newer write reaches only two replicas; the third stays at v1.
	c.net.setDown(true, owners[2])
	if _, err := c.coords["n1"].Write(ctx, rec("us1", tile, 2)); err != nil {
		t.Fatal(err)
	}
	c.net.setDown(false, owners[2])
	for i := 0; i < 50; i++ {
		res, err := c.coords[owners[i%3]].Read(ctx, tile, "us1")
		if err != nil {
			t.Fatal(err)
		}
		if !res.Found || res.Record.Event.Updated != 2 {
			t.Fatalf("read %d returned %+v", i, res)
		}
	}
}

func TestReadNotFoundAndQuorumFailure(t *testing.T) {
	c := newCluster(DefaultConfig, "n1", "n2", "n3")
	res, err := c.coords["n1"].Read(context.Background(), "0_0", "nope")
	if err != nil || res.Found || res.Replies != 2 {
		t.Fatalf("res=%+v err=%v", res, err)
	}
	c.net.setDown(true, "n2", "n3")
	if _, err := c.coords["n1"].Read(context.Background(), "0_0", "nope"); !errors.Is(err, ErrQuorum) {
		t.Fatalf("err = %v, want ErrQuorum", err)
	}
}

func TestTooFewNodesForQuorum(t *testing.T) {
	c := newCluster(DefaultConfig, "n1")
	if _, err := c.coords["n1"].Write(context.Background(), rec("a", "0_0", 1)); !errors.Is(err, ErrQuorum) {
		t.Fatalf("err = %v", err)
	}
}

// A per-request quorum overrides Config.R: one replica holds an older
// version, so R=1 from that replica returns it while R=3 returns the newest.
func TestReadQuorumOverride(t *testing.T) {
	c := newCluster(DefaultConfig, "n1", "n2", "n3")
	ctx := context.Background()
	tile := ingest.Tile("0_0")
	if _, err := c.coords["n1"].Write(ctx, rec("a", tile, 1)); err != nil {
		t.Fatal(err)
	}
	waitAll(t, c, tile, "a", 1)
	c.net.setDown(true, "n3")
	if _, err := c.coords["n1"].Write(ctx, rec("a", tile, 2)); err != nil {
		t.Fatal(err)
	}
	waitRefused(t, c, "n3", 1)
	// n3 still holds v1. Cut n3 off from the others, so its only reply is
	// its own local copy.
	c.net.setDown(false, "n3")
	c.net.setDown(true, "n1", "n2")
	res, err := c.coords["n3"].ReadQuorum(ctx, tile, "a", 1)
	if err != nil || res.Record.Event.Updated != 1 || res.Replies != 1 {
		t.Fatalf("R=1: res=%+v err=%v", res, err)
	}
	if _, err := c.coords["n3"].ReadQuorum(ctx, tile, "a", 2); !errors.Is(err, ErrQuorum) {
		t.Fatalf("R=2 with two replicas down: err = %v", err)
	}
	c.net.setDown(false, "n1", "n2")
	res, err = c.coords["n3"].ReadQuorum(ctx, tile, "a", 3)
	if err != nil || res.Record.Event.Updated != 2 || res.Replies != 3 {
		t.Fatalf("R=3: res=%+v err=%v", res, err)
	}
	for _, r := range []int{-1, 4} {
		if _, err := c.coords["n1"].ReadQuorum(ctx, tile, "a", r); !errors.Is(err, ErrBadQuorum) {
			t.Fatalf("r=%d: err = %v", r, err)
		}
	}
}
