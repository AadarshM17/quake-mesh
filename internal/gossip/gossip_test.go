package gossip

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"testing"
	"testing/quick"
)

// memNet delivers messages by calling the target node directly; crashed
// nodes neither send nor answer.
type memNet struct {
	nodes   map[string]*Node
	crashed map[string]bool
}

var errDown = errors.New("node down")

type memTransport struct {
	net  *memNet
	self string
}

func (t memTransport) Ping(_ context.Context, node string, m Message) (Message, error) {
	if t.net.crashed[t.self] || t.net.crashed[node] {
		return Message{}, errDown
	}
	return t.net.nodes[node].HandlePing(m), nil
}

func (t memTransport) PingReq(ctx context.Context, via, target string, m Message) (Message, error) {
	if t.net.crashed[t.self] || t.net.crashed[via] {
		return Message{}, errDown
	}
	return t.net.nodes[via].HandlePingReq(ctx, target, m)
}

func newMemNet(seed int64, size int) (*memNet, []string) {
	ids := make([]string, size)
	for i := range ids {
		ids[i] = fmt.Sprintf("n%d", i+1)
	}
	mn := &memNet{nodes: map[string]*Node{}, crashed: map[string]bool{}}
	for _, id := range ids {
		mn.nodes[id] = New(id, ids, memTransport{net: mn, self: id}, Config{Seed: seed})
	}
	return mn, ids
}

// round ticks every live node once, in id order.
func (mn *memNet) round(ids []string) {
	for _, id := range ids {
		if !mn.crashed[id] {
			mn.nodes[id].Tick(context.Background())
		}
	}
}

func TestStateJSON(t *testing.T) {
	b, err := json.Marshal(Member{ID: "n1", State: Suspect, Incarnation: 4})
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != `{"id":"n1","state":"suspect","incarnation":4}` {
		t.Fatalf("got %s", b)
	}
	var m Member
	if err := json.Unmarshal([]byte(`{"id":"n2","state":"dead","incarnation":1}`), &m); err != nil {
		t.Fatal(err)
	}
	if m != (Member{ID: "n2", State: Dead, Incarnation: 1}) {
		t.Fatalf("got %+v", m)
	}
	if err := json.Unmarshal([]byte(`{"state":"gone"}`), &m); err == nil {
		t.Fatal("expected error for unknown state")
	}
}

func TestOverridesOrder(t *testing.T) {
	cases := []struct {
		u, l Member
		want bool
	}{
		{Member{State: Suspect, Incarnation: 1}, Member{State: Alive, Incarnation: 1}, true},
		{Member{State: Alive, Incarnation: 1}, Member{State: Suspect, Incarnation: 1}, false},
		{Member{State: Alive, Incarnation: 2}, Member{State: Suspect, Incarnation: 1}, true},
		{Member{State: Alive, Incarnation: 2}, Member{State: Dead, Incarnation: 1}, true},
		{Member{State: Dead, Incarnation: 1}, Member{State: Alive, Incarnation: 2}, false},
		{Member{State: Dead, Incarnation: 1}, Member{State: Suspect, Incarnation: 1}, true},
		{Member{State: Alive, Incarnation: 1}, Member{State: Alive, Incarnation: 1}, false},
	}
	for _, c := range cases {
		if got := Overrides(c.u, c.l); got != c.want {
			t.Errorf("Overrides(%+v, %+v) = %v", c.u, c.l, got)
		}
	}
}

// randList draws a member list over a small id pool so updates collide.
type randList []Member

func (randList) Generate(r *rand.Rand, _ int) reflect.Value {
	l := make(randList, r.Intn(6))
	for i := range l {
		l[i] = Member{ID: fmt.Sprintf("m%d", r.Intn(4)), State: State(r.Intn(3)), Incarnation: uint64(r.Intn(3))}
	}
	return reflect.ValueOf(l)
}

func view(lists ...randList) []Member {
	n := New("self", nil, nil, Config{})
	for _, l := range lists {
		n.Merge(l)
	}
	return n.Members()
}

// Merging member lists must not depend on order or repetition, so any
// gossip path that delivers the same updates ends in the same view.
func TestMergeProperties(t *testing.T) {
	cfg := &quick.Config{MaxCount: 2000, Rand: rand.New(rand.NewSource(1))}
	comm := func(a, b randList) bool { return reflect.DeepEqual(view(a, b), view(b, a)) }
	assoc := func(a, b, c randList) bool {
		ab := randList(view(a, b))
		bc := randList(view(b, c))
		return reflect.DeepEqual(view(ab, c), view(a, bc))
	}
	idem := func(a, b randList) bool { return reflect.DeepEqual(view(a, b, b), view(a, b)) }
	for name, f := range map[string]any{"commutative": comm, "associative": assoc, "idempotent": idem} {
		if err := quick.Check(f, cfg); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestRefuteSuspicion(t *testing.T) {
	n := New("n1", []string{"n1", "n2"}, nil, Config{})
	n.Merge([]Member{{ID: "n1", State: Suspect, Incarnation: 0}})
	if m, _ := n.Member("n1"); m.State != Alive || m.Incarnation != 1 {
		t.Fatalf("after suspicion: %+v", m)
	}
	n.Merge([]Member{{ID: "n1", State: Dead, Incarnation: 4}})
	if m, _ := n.Member("n1"); m.Incarnation != 5 {
		t.Fatalf("after dead@4: %+v", m)
	}
	n.Merge([]Member{{ID: "n1", State: Alive, Incarnation: 5}}) // its own echo
	if m, _ := n.Member("n1"); m.Incarnation != 5 || n.Stats().Refuted != 2 {
		t.Fatalf("after echo: %+v %+v", m, n.Stats())
	}
}

func TestSuspectExpiresAfterSuspectRounds(t *testing.T) {
	n := New("n1", []string{"n1", "n2"}, nil, Config{SuspectRounds: 3, ReconnectEvery: -1})
	n.Merge([]Member{{ID: "n2", State: Suspect}})
	// n2 is the only probe target; give it a transport that never answers.
	n.Transport = memTransport{net: &memNet{crashed: map[string]bool{"n2": true}}, self: "n1"}
	for r := 1; r <= 2; r++ {
		n.Tick(context.Background())
		if m, _ := n.Member("n2"); m.State != Suspect {
			t.Fatalf("round %d: %v", r, m.State)
		}
	}
	p := n.Tick(context.Background())
	if m, _ := n.Member("n2"); m.State != Dead || len(p.Dead) != 1 {
		t.Fatalf("round 3: %+v %+v", m, p)
	}
	// Dead members are not probed.
	if p := n.Tick(context.Background()); p.Target != "" {
		t.Fatalf("probed %q", p.Target)
	}
}

func TestEveryMemberProbedOncePerPass(t *testing.T) {
	mn, ids := newMemNet(3, 6)
	n := mn.nodes["n1"]
	for pass := 0; pass < 4; pass++ {
		seen := map[string]bool{}
		for i := 0; i < len(ids)-1; i++ {
			p := n.Tick(context.Background())
			if !p.Acked || seen[p.Target] || p.Target == "n1" {
				t.Fatalf("pass %d: %+v seen %v", pass, p, seen)
			}
			seen[p.Target] = true
		}
	}
}

// A partition-style failure: n3 cannot reach n1 directly, but n1's helpers
// can, so n1 must not suspect it.
func TestIndirectProbeAvoidsSuspicion(t *testing.T) {
	mn, ids := newMemNet(1, 4)
	n1 := mn.nodes["n1"]
	n1.Transport = blockLink{inner: memTransport{net: mn, self: "n1"}, to: "n3"}
	for r := 0; r < 20; r++ {
		mn.round(ids)
		if p := n1.Tick(context.Background()); p.Target == "n3" && (!p.Acked || !p.Indirect) {
			t.Fatalf("probe of n3: %+v", p)
		}
	}
	for _, id := range ids {
		for _, m := range mn.nodes[id].Members() {
			if m.State != Alive || m.Incarnation != 0 {
				t.Fatalf("%s sees %+v", id, m)
			}
		}
	}
}

type blockLink struct {
	inner Transport
	to    string
}

func (b blockLink) Ping(ctx context.Context, node string, m Message) (Message, error) {
	if node == b.to {
		return Message{}, errDown
	}
	return b.inner.Ping(ctx, node, m)
}

func (b blockLink) PingReq(ctx context.Context, via, target string, m Message) (Message, error) {
	return b.inner.PingReq(ctx, via, target, m)
}

// In memory, a crashed node goes suspect then dead everywhere, and after a
// restart with a blank state it refutes and is alive everywhere again.
func TestCrashAndRejoinInMemory(t *testing.T) {
	mn, ids := newMemNet(7, 5)
	for r := 0; r < 10; r++ {
		mn.round(ids)
	}
	mn.crashed["n3"] = true
	deadAt := 0
	for r := 1; r <= 30 && deadAt == 0; r++ {
		mn.round(ids)
		all := true
		for _, id := range ids {
			if id != "n3" {
				m, _ := mn.nodes[id].Member("n3")
				all = all && m.State == Dead
			}
		}
		if all {
			deadAt = r
		}
	}
	if deadAt == 0 {
		t.Fatal("n3 not dead everywhere after 30 rounds")
	}
	delete(mn.crashed, "n3")
	mn.nodes["n3"].Restart()
	aliveAt := 0
	for r := 1; r <= 30 && aliveAt == 0; r++ {
		mn.round(ids)
		all := true
		for _, id := range ids {
			m, _ := mn.nodes[id].Member("n3")
			all = all && m.State == Alive && m.Incarnation > 0
		}
		if all {
			aliveAt = r
		}
	}
	if aliveAt == 0 {
		t.Fatal("n3 did not rejoin within 30 rounds")
	}
	t.Logf("dead everywhere after %d rounds, alive again after %d", deadAt, aliveAt)
}
