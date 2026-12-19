// Package gossip is SWIM-style membership with failure detection, simplified
// for a small cluster.
//
// Every protocol round a node probes one other member, picked round-robin
// over a seeded random permutation of the members it does not believe dead.
// If the direct ping fails it asks up to IndirectChecks other members to
// ping the target for it (ping-req). If none of them gets an ack either, the
// target becomes suspect. A suspect that is not refuted within SuspectRounds
// of the suspecting node's own rounds becomes dead.
//
// Each member has an incarnation number that only the member itself raises.
// States are spread by piggybacking: every ping, ping-req and ack carries the
// sender's whole member list, and the receiver merges it. A member that hears
// it is suspect or dead at its current incarnation refutes by raising its
// incarnation and announcing itself alive, which overrides the older claim.
// That is also how a restarted node rejoins after the others declared it
// dead.
//
// Simplifications against the SWIM paper: whole member lists instead of a
// bounded piggyback buffer, rounds counted per node rather than in wall-clock
// time, and dead members are kept (not removed) and probed every
// ReconnectEvery rounds so a restarted or partitioned node can come back.
package gossip

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"math/rand"
	"sort"
	"sync"
	"time"
)

// State is a member's liveness as one node sees it.
type State int

// Member states, in the order they override each other at equal incarnation.
const (
	Alive State = iota
	Suspect
	Dead
)

func (s State) String() string {
	switch s {
	case Alive:
		return "alive"
	case Suspect:
		return "suspect"
	case Dead:
		return "dead"
	}
	return fmt.Sprintf("State(%d)", int(s))
}

// MarshalText encodes the state as alive, suspect or dead.
func (s State) MarshalText() ([]byte, error) {
	if s < Alive || s > Dead {
		return nil, fmt.Errorf("gossip: bad state %d", int(s))
	}
	return []byte(s.String()), nil
}

// UnmarshalText parses alive, suspect or dead.
func (s *State) UnmarshalText(b []byte) error {
	switch string(b) {
	case "alive":
		*s = Alive
	case "suspect":
		*s = Suspect
	case "dead":
		*s = Dead
	default:
		return fmt.Errorf("gossip: unknown state %q", b)
	}
	return nil
}

// Member is one entry of a membership list.
type Member struct {
	ID          string `json:"id"`
	State       State  `json:"state"`
	Incarnation uint64 `json:"incarnation"`
}

// Overrides reports whether update u replaces the local entry l for the same
// member: a higher incarnation always wins, and at equal incarnation dead
// beats suspect beats alive. This is a total order on (incarnation, state),
// so merging lists is commutative, associative and idempotent.
func Overrides(u, l Member) bool {
	if u.Incarnation != l.Incarnation {
		return u.Incarnation > l.Incarnation
	}
	return u.State > l.State
}

// Message is the body of a ping, a ping-req and an ack: the sender and its
// member list.
type Message struct {
	From    string   `json:"from"`
	Members []Member `json:"members"`
}

// Transport carries gossip messages between nodes.
type Transport interface {
	// Ping sends m to node and returns node's ack.
	Ping(ctx context.Context, node string, m Message) (Message, error)
	// PingReq asks via to ping target on the sender's behalf and returns
	// via's list once target acked; an error if target did not.
	PingReq(ctx context.Context, via, target string, m Message) (Message, error)
}

// Config tunes the protocol. Zero fields take the defaults.
type Config struct {
	Seed           int64         // seeds each node's probe order (mixed with its id)
	IndirectChecks int           // members asked to ping-req a silent target (default 2)
	SuspectRounds  int           // rounds a suspect has to refute before it is dead (default 3)
	ReconnectEvery int           // probe one dead member every this many rounds (default 5; negative: never)
	PingTimeout    time.Duration // per direct or indirect probe (default 250ms)
}

// Defaults for Config.
const (
	DefaultIndirectChecks = 2
	DefaultSuspectRounds  = 3
	DefaultReconnectEvery = 5
	DefaultPingTimeout    = 250 * time.Millisecond
)

func (c Config) withDefaults() Config {
	if c.IndirectChecks == 0 {
		c.IndirectChecks = DefaultIndirectChecks
	}
	if c.SuspectRounds == 0 {
		c.SuspectRounds = DefaultSuspectRounds
	}
	if c.ReconnectEvery == 0 {
		c.ReconnectEvery = DefaultReconnectEvery
	}
	if c.PingTimeout == 0 {
		c.PingTimeout = DefaultPingTimeout
	}
	return c
}

// Stats counts one node's protocol activity.
type Stats struct {
	Rounds     int `json:"rounds"`
	Pings      int `json:"pings"`      // direct probes sent
	Acks       int `json:"acks"`       // direct probes acked
	PingReqs   int `json:"pingReqs"`   // indirect probes requested
	Suspected  int `json:"suspected"`  // members this node suspected itself
	Declared   int `json:"declared"`   // suspects this node declared dead
	Refuted    int `json:"refuted"`    // times this node raised its own incarnation
	Reconnects int `json:"reconnects"` // dead members that answered a reconnect probe
}

// ErrNoAck means neither the target nor any helper answered a probe.
var ErrNoAck = errors.New("gossip: no ack")

type entry struct {
	Member
	suspectedAt int // round of this node when the suspicion was set or learned
}

// Node is one member's view of the cluster and its side of the protocol.
type Node struct {
	Self      string
	Transport Transport

	cfg   Config
	peers []string

	mu      sync.Mutex
	members map[string]*entry
	round   int
	rng     *rand.Rand
	order   []string
	pos     int
	stats   Stats
}

// New returns a node that starts out believing itself and every peer alive
// at incarnation 0.
func New(self string, peers []string, tr Transport, cfg Config) *Node {
	n := &Node{Self: self, Transport: tr, cfg: cfg.withDefaults(), peers: append([]string(nil), peers...)}
	n.reset()
	return n
}

// Restart drops everything the node knew, as a process restart would: it
// is back at incarnation 0 with every peer alive and must refute whatever
// the others concluded while it was down.
func (n *Node) Restart() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.reset()
}

func (n *Node) reset() {
	n.members = map[string]*entry{n.Self: {Member: Member{ID: n.Self}}}
	for _, p := range n.peers {
		if p != n.Self {
			n.members[p] = &entry{Member: Member{ID: p}}
		}
	}
	h := fnv.New64a()
	fmt.Fprintf(h, "%d|%s", n.cfg.Seed, n.Self)
	n.rng = rand.New(rand.NewSource(int64(h.Sum64())))
	n.round, n.order, n.pos, n.stats = 0, nil, 0, Stats{}
}

// Members returns the node's current list, sorted by id.
func (n *Node) Members() []Member {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.listLocked()
}

// Member returns the node's view of one member.
func (n *Node) Member(id string) (Member, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	e, ok := n.members[id]
	if !ok {
		return Member{}, false
	}
	return e.Member, true
}

// Stats returns the protocol counters.
func (n *Node) Stats() Stats {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.stats
}

// Round returns how many protocol rounds this node has run.
func (n *Node) Round() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.round
}

func (n *Node) listLocked() []Member {
	out := make([]Member, 0, len(n.members))
	for _, e := range n.members {
		out = append(out, e.Member)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func (n *Node) message() Message {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Message{From: n.Self, Members: n.listLocked()}
}

// Merge folds a received list into this node's view and refutes any claim
// that this node is suspect or dead.
func (n *Node) Merge(ms []Member) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, u := range ms {
		if u.ID == "" {
			continue
		}
		if u.ID == n.Self {
			me := n.members[n.Self]
			if u.Incarnation > me.Incarnation || (u.Incarnation == me.Incarnation && u.State != Alive) {
				inc := u.Incarnation
				if u.State != Alive {
					inc++
					n.stats.Refuted++
				}
				if inc > me.Incarnation {
					me.Incarnation = inc
				}
			}
			continue
		}
		l, ok := n.members[u.ID]
		if !ok {
			l = &entry{Member: u}
			n.members[u.ID] = l
		} else if Overrides(u, l.Member) {
			l.Member = u
		} else {
			continue
		}
		if u.State == Suspect {
			l.suspectedAt = n.round
		}
	}
}

// HandlePing answers a direct ping: merge the sender's list, reply with ours.
func (n *Node) HandlePing(m Message) Message {
	n.Merge(m.Members)
	return n.message()
}

// HandlePingReq pings target on behalf of the sender of m and returns this
// node's list after target acked, or ErrNoAck.
func (n *Node) HandlePingReq(ctx context.Context, target string, m Message) (Message, error) {
	n.Merge(m.Members)
	ctx, cancel := context.WithTimeout(ctx, n.cfg.PingTimeout)
	defer cancel()
	ack, err := n.Transport.Ping(ctx, target, n.message())
	if err != nil {
		return Message{}, fmt.Errorf("%w from %s via %s: %v", ErrNoAck, target, n.Self, err)
	}
	n.Merge(ack.Members)
	return n.message(), nil
}

// Probe is what happened in one round.
type Probe struct {
	Round     int
	Target    string // "" when there was nobody to probe
	Acked     bool   // direct or indirect ack
	Indirect  bool   // the ack came through a ping-req
	Suspected bool   // this round made the target suspect
	Dead      []string
	Reconnect string // dead member probed this round, if any
}

// Tick runs one protocol round: expire suspicions, probe the next member,
// and every ReconnectEvery rounds also probe one dead member. Rounds of one
// node must not overlap; nodes may run them concurrently with each other.
func (n *Node) Tick(ctx context.Context) Probe {
	n.mu.Lock()
	n.round++
	n.stats.Rounds++
	p := Probe{Round: n.round}
	for _, id := range n.sortedIDsLocked() {
		e := n.members[id]
		if e.State == Suspect && n.round-e.suspectedAt >= n.cfg.SuspectRounds {
			e.State = Dead
			n.stats.Declared++
			p.Dead = append(p.Dead, id)
		}
	}
	p.Target = n.nextTargetLocked()
	reconnect := ""
	if n.cfg.ReconnectEvery > 0 && n.round%n.cfg.ReconnectEvery == 0 {
		var dead []string
		for _, id := range n.sortedIDsLocked() {
			if n.members[id].State == Dead {
				dead = append(dead, id)
			}
		}
		if len(dead) > 0 {
			reconnect = dead[n.rng.Intn(len(dead))]
		}
	}
	n.mu.Unlock()

	if p.Target != "" {
		p.Acked, p.Indirect = n.probe(ctx, p.Target)
		if !p.Acked {
			n.mu.Lock()
			if e := n.members[p.Target]; e.State == Alive {
				e.State, e.suspectedAt = Suspect, n.round
				n.stats.Suspected++
				p.Suspected = true
			}
			n.mu.Unlock()
		}
	}
	if reconnect != "" {
		p.Reconnect = reconnect
		pctx, cancel := context.WithTimeout(ctx, n.cfg.PingTimeout)
		ack, err := n.Transport.Ping(pctx, reconnect, n.message())
		cancel()
		if err == nil {
			n.Merge(ack.Members)
			n.mu.Lock()
			n.stats.Reconnects++
			n.mu.Unlock()
		}
	}
	return p
}

// Run calls Tick every interval until ctx ends.
func (n *Node) Run(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			n.Tick(ctx)
		}
	}
}

// probe pings target directly, then through up to IndirectChecks helpers.
func (n *Node) probe(ctx context.Context, target string) (acked, indirect bool) {
	msg := n.message()
	pctx, cancel := context.WithTimeout(ctx, n.cfg.PingTimeout)
	ack, err := n.Transport.Ping(pctx, target, msg)
	cancel()
	n.mu.Lock()
	n.stats.Pings++
	if err == nil {
		n.stats.Acks++
	}
	helpers := n.helpersLocked(target)
	n.mu.Unlock()
	if err == nil {
		n.Merge(ack.Members)
		return true, false
	}
	// Helpers are asked one after another, not in parallel, so a seeded run
	// sends the same messages in the same order every time.
	for _, h := range helpers {
		n.mu.Lock()
		n.stats.PingReqs++
		n.mu.Unlock()
		// A helper needs time for its own ping to the target.
		hctx, cancel := context.WithTimeout(ctx, 2*n.cfg.PingTimeout)
		ack, err := n.Transport.PingReq(hctx, h, target, n.message())
		cancel()
		if err == nil {
			n.Merge(ack.Members)
			return true, true
		}
	}
	return false, false
}

// nextTargetLocked walks a seeded permutation of the live and suspect
// members, reshuffling after each full pass.
func (n *Node) nextTargetLocked() string {
	for attempt := 0; attempt < 2; attempt++ {
		for n.pos < len(n.order) {
			id := n.order[n.pos]
			n.pos++
			if e, ok := n.members[id]; ok && e.State != Dead {
				return id
			}
		}
		n.order = n.order[:0]
		for _, id := range n.sortedIDsLocked() {
			if id != n.Self && n.members[id].State != Dead {
				n.order = append(n.order, id)
			}
		}
		n.rng.Shuffle(len(n.order), func(i, j int) { n.order[i], n.order[j] = n.order[j], n.order[i] })
		n.pos = 0
	}
	return ""
}

// helpersLocked picks up to IndirectChecks random alive members other than
// self and target.
func (n *Node) helpersLocked(target string) []string {
	var c []string
	for _, id := range n.sortedIDsLocked() {
		if id != n.Self && id != target && n.members[id].State == Alive {
			c = append(c, id)
		}
	}
	n.rng.Shuffle(len(c), func(i, j int) { c[i], c[j] = c[j], c[i] })
	if len(c) > n.cfg.IndirectChecks {
		c = c[:n.cfg.IndirectChecks]
	}
	return c
}

func (n *Node) sortedIDsLocked() []string {
	ids := make([]string, 0, len(n.members))
	for id := range n.members {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}
