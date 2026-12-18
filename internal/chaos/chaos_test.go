package chaos

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/replicate"
	"github.com/AadarshM17/quake-mesh/internal/ring"
	"github.com/AadarshM17/quake-mesh/internal/store"
)

// memTransport delivers straight into per-node stores and remembers the
// order puts arrived in.
type memTransport struct {
	stores map[string]*store.Store
	mu     sync.Mutex
	order  []string
}

func (m *memTransport) PutReplica(_ context.Context, n string, r store.Record) error {
	m.mu.Lock()
	m.order = append(m.order, n+":"+r.Event.ID)
	m.mu.Unlock()
	m.stores[n].Put(r)
	return nil
}

func (m *memTransport) GetReplica(_ context.Context, n, id string) (store.Record, bool, error) {
	r, ok := m.stores[n].Get(id)
	return r, ok, nil
}

var nodes = []string{"n1", "n2", "n3", "n4", "n5"}

type testCluster struct {
	net    *Net
	ring   *ring.Ring
	coords map[string]*replicate.Coordinator
}

func newTestCluster(opts Options) *testCluster {
	mem := &memTransport{stores: map[string]*store.Store{}}
	net := New(mem, opts)
	rg := ring.New(64, nodes...)
	c := &testCluster{net: net, ring: rg, coords: map[string]*replicate.Coordinator{}}
	for _, id := range nodes {
		mem.stores[id] = store.New()
		c.coords[id] = &replicate.Coordinator{Self: id, Ring: rg, Local: mem.stores[id],
			Transport: net.Transport(id), Config: replicate.DefaultConfig}
	}
	return c
}

func rec(id string, tile ingest.Tile, updated int64) store.Record {
	return store.Record{Event: ingest.Event{ID: id, IDs: []string{id}, Tile: tile, Updated: updated}, Origin: "n1"}
}

func tileOf(i int) ingest.Tile { return ingest.Tile(fmt.Sprintf("%d_%d", i%90, (i*7)%180)) }

// remote counts the owners of tile other than coordinator, which is how many
// messages one quorum operation sends through the Net.
func (c *testCluster) remote(tile ingest.Tile, coordinator string) int {
	k := 0
	for _, o := range c.ring.Owners(string(tile), 3) {
		if o != coordinator {
			k++
		}
	}
	return k
}

// waitLog waits until the Net has decided n messages. Coordinators return
// after a quorum while the remaining sends go on in the background; waiting
// keeps a schedule step from landing between two sends of one operation.
func waitLog(t *testing.T, net *Net, n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for len(net.Log()) < n {
		if time.Now().After(deadline) {
			t.Fatalf("log has %d entries, want %d", len(net.Log()), n)
		}
		time.Sleep(100 * time.Microsecond)
	}
}

// workload runs 200 writes and 200 reads with a seeded schedule step every
// 40 operations, and returns the outcome of each operation and the sorted
// fault log.
func workload(t *testing.T, seed int64) ([]string, []Entry, []Step) {
	c := newTestCluster(Options{Seed: seed, Drop: 0.1, Delay: 0.2, MaxDelay: 2 * time.Millisecond,
		Reorder: 0.1, ReorderWait: 2 * time.Millisecond})
	sched := RandomSchedule(seed, nodes, 10)
	ctx := context.Background()
	var outcomes []string
	sent := 0
	for i := 0; i < 400; i++ {
		if i%40 == 0 {
			waitLog(t, c.net, sent)
			c.net.Apply(sched[i/40])
		}
		coord := nodes[i%len(nodes)]
		tile := tileOf(i / 2)
		id := fmt.Sprintf("ev%d", i/2)
		var err error
		if i%2 == 0 {
			_, err = c.coords[coord].Write(ctx, rec(id, tile, int64(i)))
		} else {
			_, err = c.coords[coord].Read(ctx, tile, id)
		}
		sent += c.remote(tile, coord)
		outcomes = append(outcomes, fmt.Sprintf("%d:%v", i, err == nil))
	}
	waitLog(t, c.net, sent)
	return outcomes, c.net.SortedLog(), sched
}

func TestSameSeedSameFaults(t *testing.T) {
	out1, log1, s1 := workload(t, 7)
	out2, log2, s2 := workload(t, 7)
	if !reflect.DeepEqual(s1, s2) {
		t.Fatal("schedules differ for the same seed")
	}
	if !reflect.DeepEqual(log1, log2) {
		for i := range log1 {
			if i < len(log2) && log1[i] != log2[i] {
				t.Fatalf("logs differ at %d: %v vs %v", i, log1[i], log2[i])
			}
		}
		t.Fatalf("logs differ in length: %d vs %d", len(log1), len(log2))
	}
	if !reflect.DeepEqual(out1, out2) {
		t.Fatal("operation outcomes differ for the same seed")
	}
	counts := map[Fault]int{}
	for _, e := range log1 {
		counts[e.Fault]++
	}
	for _, f := range []Fault{Deliver, Drop, Delay, Reorder, Partitioned, Crashed} {
		if counts[f] == 0 {
			t.Errorf("workload never produced %s", f)
		}
	}
	t.Logf("seed 7: %d messages %v", len(log1), counts)

	_, log3, _ := workload(t, 8)
	if reflect.DeepEqual(log1, log3) {
		t.Fatal("seeds 7 and 8 gave the same fault log")
	}
}

func TestRandomSchedule(t *testing.T) {
	a := RandomSchedule(3, nodes, 50)
	if !reflect.DeepEqual(a, RandomSchedule(3, []string{"n5", "n4", "n3", "n2", "n1"}, 50)) {
		t.Fatal("same seed, different schedule")
	}
	if reflect.DeepEqual(a, RandomSchedule(4, nodes, 50)) {
		t.Fatal("different seeds, same schedule")
	}
	crashed := map[string]bool{}
	partitioned := false
	kinds := map[StepKind]int{}
	for i, s := range a {
		kinds[s.Kind]++
		switch s.Kind {
		case StepPartition:
			if partitioned || len(s.Groups) != 2 || len(s.Groups[0]) == 0 || len(s.Groups[1]) == 0 ||
				len(s.Groups[0])+len(s.Groups[1]) != len(nodes) {
				t.Fatalf("step %d: bad %v", i, s)
			}
			partitioned = true
		case StepHeal:
			if !partitioned {
				t.Fatalf("step %d: heal without partition", i)
			}
			partitioned = false
		case StepCrash:
			if crashed[s.Node] {
				t.Fatalf("step %d: %s crashed twice", i, s.Node)
			}
			crashed[s.Node] = true
			if len(crashed) > (len(nodes)-1)/2 {
				t.Fatalf("step %d: %d nodes down, majority lost", i, len(crashed))
			}
		case StepRestart:
			if !crashed[s.Node] {
				t.Fatalf("step %d: restart of running %s", i, s.Node)
			}
			delete(crashed, s.Node)
		}
	}
	if len(kinds) != 4 {
		t.Fatalf("50 steps used only %v", kinds)
	}
}

func TestZeroOptionsDeliverEverything(t *testing.T) {
	c := newTestCluster(Options{})
	for i := 0; i < 50; i++ {
		if _, err := c.coords[nodes[i%5]].Write(context.Background(), rec(fmt.Sprint(i), tileOf(i), 1)); err != nil {
			t.Fatal(err)
		}
	}
	for _, e := range c.net.Log() {
		if e.Fault != Deliver {
			t.Fatalf("unexpected fault %v", e)
		}
	}
}

func TestDropCrashPartitionErrors(t *testing.T) {
	ctx := context.Background()
	mem := &memTransport{stores: map[string]*store.Store{"n1": store.New(), "n2": store.New(), "n3": store.New()}}
	n := New(mem, Options{Drop: 1})
	if err := n.Transport("n1").PutReplica(ctx, "n2", rec("a", "0_0", 1)); !errors.Is(err, ErrDropped) {
		t.Fatalf("drop: %v", err)
	}

	n = New(mem, Options{})
	n.Crash("n2")
	if !n.IsCrashed("n2") {
		t.Fatal("IsCrashed")
	}
	if err := n.Transport("n1").PutReplica(ctx, "n2", rec("a", "0_0", 1)); !errors.Is(err, ErrCrashed) {
		t.Fatalf("to crashed: %v", err)
	}
	if _, _, err := n.Transport("n2").GetReplica(ctx, "n1", "a"); !errors.Is(err, ErrCrashed) {
		t.Fatalf("from crashed: %v", err)
	}
	n.Restart("n2")
	if err := n.Transport("n1").PutReplica(ctx, "n2", rec("a", "0_0", 1)); err != nil {
		t.Fatalf("after restart: %v", err)
	}

	n.Partition([]string{"n1"}, []string{"n2"}) // n3 unnamed: its own group
	for _, pair := range [][2]string{{"n1", "n2"}, {"n2", "n1"}, {"n1", "n3"}, {"n3", "n2"}} {
		if err := n.Transport(pair[0]).PutReplica(ctx, pair[1], rec("b", "0_0", 1)); !errors.Is(err, ErrPartitioned) {
			t.Fatalf("%v: %v", pair, err)
		}
	}
	n.Heal()
	if err := n.Transport("n1").PutReplica(ctx, "n3", rec("b", "0_0", 1)); err != nil {
		t.Fatalf("after heal: %v", err)
	}
}

func TestDelayHonoursContext(t *testing.T) {
	mem := &memTransport{stores: map[string]*store.Store{"n2": store.New()}}
	n := New(mem, Options{Delay: 1, MaxDelay: time.Hour})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := n.Transport("n1").PutReplica(ctx, "n2", rec("a", "0_0", 1))
	// The drawn delay could in principle be under 5ms; the seed-0 draw is not.
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v after %v, delay %v", err, time.Since(start), n.Log()[0].Delay)
	}
	if mem.stores["n2"].Stats().Events != 0 {
		t.Fatal("delayed message delivered after its context ended")
	}
}

// A held message lands after the next message on the same link.
func TestReorderDeliversAfterLaterMessage(t *testing.T) {
	// Find a seed where the first put on n1->n2 is held and the second is not.
	var seed int64 = -1
	for s := int64(0); s < 1000; s++ {
		probe := New(nil, Options{Seed: s, Reorder: 0.5})
		if probe.decide("n1", "n2", "put", "a@1").Fault == Reorder &&
			probe.decide("n1", "n2", "put", "b@1").Fault == Deliver {
			seed = s
			break
		}
	}
	if seed < 0 {
		t.Fatal("no suitable seed")
	}
	mem := &memTransport{stores: map[string]*store.Store{"n2": store.New()}}
	n := New(mem, Options{Seed: seed, Reorder: 0.5, ReorderWait: 5 * time.Second})
	tr := n.Transport("n1")
	done := make(chan error)
	go func() { done <- tr.PutReplica(context.Background(), "n2", rec("a", "0_0", 1)) }()
	for {
		n.mu.Lock()
		h := len(n.held["n1|n2"])
		n.mu.Unlock()
		if h == 1 {
			break
		}
		time.Sleep(100 * time.Microsecond)
	}
	if err := tr.PutReplica(context.Background(), "n2", rec("b", "0_0", 1)); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("held message was not released by the later one")
	}
	if want := []string{"n2:b", "n2:a"}; !reflect.DeepEqual(mem.order, want) {
		t.Fatalf("order %v, want %v", mem.order, want)
	}
}

// Isolating one node: every W=2 write it coordinates fails, and the other
// four nodes keep accepting writes.
func TestIsolatedNodeCannotReachWriteQuorum(t *testing.T) {
	c := newTestCluster(Options{})
	c.net.Partition([]string{"n1"}, []string{"n2", "n3", "n4", "n5"})
	ctx := context.Background()
	for i := 0; i < 100; i++ {
		tile := tileOf(i)
		_, err := c.coords["n1"].Write(ctx, rec(fmt.Sprint(i), tile, 1))
		if !errors.Is(err, replicate.ErrQuorum) {
			t.Fatalf("n1 write %d: err = %v, want ErrQuorum", i, err)
		}
		majority := 0
		for _, o := range c.ring.Owners(string(tile), 3) {
			if o != "n1" {
				majority++
			}
		}
		_, err = c.coords["n2"].Write(ctx, rec(fmt.Sprint(i), tile, 2))
		if (err == nil) != (majority >= 2) {
			t.Fatalf("n2 write %d with %d reachable owners: err = %v", i, majority, err)
		}
	}
}
