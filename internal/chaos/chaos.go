// Package chaos injects faults between quake-mesh nodes. A Net wraps the
// real replicate.Transport and hands each node its own view (Net.Transport),
// which a replicate.Coordinator uses unchanged. The Net can drop, delay and
// reorder replica messages, split the nodes into partition groups, and crash
// and restart nodes.
//
// Faults are reproducible. Whether a message is dropped, delayed or held back
// is not drawn from a shared random stream, whose order would depend on how
// goroutines are scheduled. It is a hash of the seed and the message itself:
// sender, receiver, operation, record id and version, and how many times that
// exact message has been sent before. The same seed and the same sequence of
// operations therefore give the same faults on every run.
package chaos

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"sort"
	"sync"
	"time"

	"github.com/AadarshM17/quake-mesh/internal/replicate"
	"github.com/AadarshM17/quake-mesh/internal/store"
)

// Errors returned for messages the Net does not deliver.
var (
	ErrDropped     = errors.New("chaos: message dropped")
	ErrPartitioned = errors.New("chaos: nodes are partitioned")
	ErrCrashed     = errors.New("chaos: node crashed")
)

// Options set the message-level fault rates. Rates are probabilities in
// [0, 1] applied to each message independently.
type Options struct {
	Seed        int64
	Drop        float64       // share of messages lost
	Delay       float64       // share of messages delayed by up to MaxDelay
	MaxDelay    time.Duration // upper bound of an injected delay
	Reorder     float64       // share of messages held until a later message on the same link lands
	ReorderWait time.Duration // how long a held message waits for a later one (default 20ms)
}

// Fault is what the Net did to one message.
type Fault string

// Fault kinds recorded in the log.
const (
	Deliver     Fault = "deliver"
	Drop        Fault = "drop"
	Delay       Fault = "delay"
	Reorder     Fault = "reorder"
	Partitioned Fault = "partitioned"
	Crashed     Fault = "crashed"
)

// Entry is one logged message decision.
type Entry struct {
	From, To string
	Op       string // "put" or "get"
	Key      string // record id, plus @version for puts
	Seq      int    // how many times this exact message was sent before
	Fault    Fault
	Delay    time.Duration
}

func (e Entry) String() string {
	s := fmt.Sprintf("%s->%s %s %s#%d %s", e.From, e.To, e.Op, e.Key, e.Seq, e.Fault)
	if e.Fault == Delay {
		s += " " + e.Delay.String()
	}
	return s
}

// Net is the shared fault state for a set of nodes.
type Net struct {
	inner replicate.Transport
	opts  Options

	mu      sync.Mutex
	group   map[string]int // partition group per node; nil when healed
	crashed map[string]bool
	sent    map[string]int // times each exact message has been sent
	held    map[string][]chan struct{}
	log     []Entry
}

// New wraps inner. With zero Options the Net delivers everything.
func New(inner replicate.Transport, opts Options) *Net {
	if opts.ReorderWait == 0 {
		opts.ReorderWait = 20 * time.Millisecond
	}
	return &Net{
		inner:   inner,
		opts:    opts,
		crashed: map[string]bool{},
		sent:    map[string]int{},
		held:    map[string][]chan struct{}{},
	}
}

// Transport returns the view of the network from node self. Plug it into
// that node's replicate.Coordinator.
func (n *Net) Transport(self string) replicate.Transport { return &endpoint{net: n, self: self} }

// Partition splits the nodes into groups. Messages only pass between nodes
// in the same group. Nodes not named in any group share one extra group.
func (n *Net) Partition(groups ...[]string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.group = map[string]int{}
	for i, g := range groups {
		for _, id := range g {
			n.group[id] = i + 1
		}
	}
}

// Heal removes any partition.
func (n *Net) Heal() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.group = nil
}

// Crash makes a node unreachable: messages to it and from it fail.
func (n *Net) Crash(id string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.crashed[id] = true
}

// Restart brings a crashed node back.
func (n *Net) Restart(id string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.crashed, id)
}

// IsCrashed reports whether id is crashed, so callers can stop sending
// client requests to it.
func (n *Net) IsCrashed(id string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.crashed[id]
}

// Log returns a copy of every message decision so far, in the order they
// were made. Concurrent senders can interleave; SortedLog gives an order
// that does not depend on scheduling.
func (n *Net) Log() []Entry {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]Entry(nil), n.log...)
}

// SortedLog returns the log sorted by message identity.
func (n *Net) SortedLog() []Entry {
	l := n.Log()
	sort.Slice(l, func(i, j int) bool { return l[i].String() < l[j].String() })
	return l
}

// Counts tallies the log by fault kind.
func (n *Net) Counts() map[Fault]int {
	n.mu.Lock()
	defer n.mu.Unlock()
	c := map[Fault]int{}
	for _, e := range n.log {
		c[e.Fault]++
	}
	return c
}

// decide picks what happens to one message and records it.
func (n *Net) decide(from, to, op, key string) Entry {
	n.mu.Lock()
	defer n.mu.Unlock()
	id := from + "|" + to + "|" + op + "|" + key
	e := Entry{From: from, To: to, Op: op, Key: key, Seq: n.sent[id]}
	n.sent[id]++
	switch {
	case n.crashed[from] || n.crashed[to]:
		e.Fault = Crashed
	case n.group != nil && n.group[from] != n.group[to]:
		e.Fault = Partitioned
	default:
		r := newStream(n.opts.Seed, id, e.Seq)
		uDrop, uDelay, uReorder, uAmount := r.float(), r.float(), r.float(), r.float()
		switch {
		case uDrop < n.opts.Drop:
			e.Fault = Drop
		case uReorder < n.opts.Reorder:
			e.Fault = Reorder
		case uDelay < n.opts.Delay && n.opts.MaxDelay > 0:
			e.Fault = Delay
			e.Delay = time.Duration(uAmount * float64(n.opts.MaxDelay))
		default:
			e.Fault = Deliver
		}
	}
	n.log = append(n.log, e)
	return e
}

// send applies the decision for one message and runs deliver if it gets
// through. A held (reordered) message is delivered only after the next
// message on the same link has been, or after ReorderWait if none comes.
func (n *Net) send(ctx context.Context, from, to, op, key string, deliver func() error) error {
	e := n.decide(from, to, op, key)
	link := from + "|" + to
	switch e.Fault {
	case Crashed:
		return fmt.Errorf("%w: %s->%s", ErrCrashed, from, to)
	case Partitioned:
		return fmt.Errorf("%w: %s->%s", ErrPartitioned, from, to)
	case Drop:
		return fmt.Errorf("%w: %s->%s %s %s", ErrDropped, from, to, op, key)
	case Delay:
		if err := sleep(ctx, e.Delay); err != nil {
			return err
		}
	case Reorder:
		ch := make(chan struct{})
		n.mu.Lock()
		n.held[link] = append(n.held[link], ch)
		n.mu.Unlock()
		t := time.NewTimer(n.opts.ReorderWait)
		defer t.Stop()
		select {
		case <-ch:
		case <-t.C:
			n.unhold(link, ch)
		case <-ctx.Done():
			n.unhold(link, ch)
			return ctx.Err()
		}
		return deliver() // held messages do not release each other
	}
	err := deliver()
	n.mu.Lock()
	held := n.held[link]
	delete(n.held, link)
	n.mu.Unlock()
	for _, ch := range held {
		close(ch)
	}
	return err
}

func (n *Net) unhold(link string, ch chan struct{}) {
	n.mu.Lock()
	defer n.mu.Unlock()
	h := n.held[link]
	for i, c := range h {
		if c == ch {
			n.held[link] = append(h[:i:i], h[i+1:]...)
			return
		}
	}
}

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type endpoint struct {
	net  *Net
	self string
}

func (p *endpoint) PutReplica(ctx context.Context, node string, r store.Record) error {
	key := fmt.Sprintf("%s@%d", r.Event.ID, r.Event.Updated)
	return p.net.send(ctx, p.self, node, "put", key, func() error {
		return p.net.inner.PutReplica(ctx, node, r)
	})
}

func (p *endpoint) GetReplica(ctx context.Context, node, id string) (store.Record, bool, error) {
	var (
		rec   store.Record
		found bool
	)
	err := p.net.send(ctx, p.self, node, "get", id, func() error {
		var err error
		rec, found, err = p.net.inner.GetReplica(ctx, node, id)
		return err
	})
	return rec, found, err
}

// stream is a splitmix64 generator seeded from the Net seed and a message.
type stream struct{ x uint64 }

func newStream(seed int64, id string, seq int) *stream {
	h := fnv.New64a()
	fmt.Fprintf(h, "%d|%s|%d", seed, id, seq)
	return &stream{x: h.Sum64()}
}

func (s *stream) next() uint64 {
	s.x += 0x9e3779b97f4a7c15
	z := s.x
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

// float returns a value in [0, 1).
func (s *stream) float() float64 { return float64(s.next()>>11) / (1 << 53) }
