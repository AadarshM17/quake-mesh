// Package scenario runs seeded partition, heal and crash scenarios against
// an in-process HTTP cluster and measures how the replicas come back
// together: how many events disagree across their owners when the partition
// heals, how many protocol rounds and how much time it takes until every
// pair of co-replicas has the same Merkle root, and how many acknowledged
// writes are missing afterwards.
//
// A scenario writes the events one at a time:
//
//  1. Healthy: the first events go through a seeded coordinator.
//  2. Split: the nodes are cut into seeded groups of the requested sizes.
//     The remaining events are written through a coordinator on each side
//     in turn, so both sides accept different writes. With Crash set, one
//     seeded node crashes halfway through the split.
//     With ReadQuorums set, every acknowledged write is then read from
//     each side at each listed read quorum, before the heal.
//  3. Heal: the partition ends and the crashed node restarts with an empty
//     store, no hints and a blank gossip view, as an in-memory process
//     would.
//  4. Converge: protocol rounds run back to back until every pair of nodes
//     has equal Merkle roots over the tiles they share.
//
// Background loops are off. The scenario drives every protocol step itself
// in rounds, so the same seed runs the same steps: in a round every live
// node runs one gossip tick (in id order), then hands over its pending
// hints, then syncs its Merkle trees with one co-replica, the next in a
// seeded rotation that its gossip view does not hold dead. Rounds also run
// every RoundEvery writes, so the gossip views see the split and the crash.
package scenario

import (
	"context"
	"fmt"
	"io"
	"math/rand"
	"sort"
	"strings"
	"time"

	"github.com/AadarshM17/quake-mesh/internal/antientropy"
	"github.com/AadarshM17/quake-mesh/internal/chaos"
	"github.com/AadarshM17/quake-mesh/internal/cluster"
	"github.com/AadarshM17/quake-mesh/internal/gossip"
	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/replicate"
)

// Config describes one scenario.
type Config struct {
	Seed   int64
	Nodes  int              // cluster size (default 5)
	Split  []int            // partition group sizes summing to Nodes, e.g. 2,3; empty: no partition
	Crash  bool             // crash one node halfway through the split, restart it empty at the heal
	Quorum replicate.Config // N, W, R (default replicate.DefaultConfig)
	Events []ingest.Event   // written in order, each once
	// Healthy is how many events are written before the split (default a
	// quarter of Events).
	Healthy int
	// RoundEvery is how many writes pass between protocol rounds while
	// writing (default 50).
	RoundEvery int
	// MaxRounds bounds the convergence phase (default 200).
	MaxRounds int
	// ReadQuorums, if set, runs a read probe at the end of the split for
	// each read quorum listed: every acknowledged write is read once from
	// each side (see ReadTally for what counts as answered and stale).
	ReadQuorums []int
	// Timeline, if set, gets one line per step.
	Timeline io.Writer
}

// Side is what one partition group did during the split.
type Side struct {
	Nodes  []string
	Acked  int
	Failed int
}

// Result is what one scenario measured.
type Result struct {
	Seed    int64
	Groups  []Side // partition groups, in the order of Config.Split
	Crashed string // node crashed during the split, "" if none

	Writes int // write attempts, one per event
	Acked  int // acknowledged by W owners
	Failed int

	// At the heal, after the crashed node restarted empty.
	DivergentEvents int // written events whose owners do not all hold the same record
	DivergentPairs  int // node pairs whose roots over their shared tiles differ
	Pairs           int // node pairs that share tiles

	Converged        bool
	Rounds           int           // rounds after the heal until all roots matched (0: equal at the heal)
	Converge         time.Duration // time spent in those rounds
	MembershipRounds int           // rounds after the heal until every node saw every node alive (0: already; -1: never)
	Pulled, Pushed   int           // records anti-entropy moved until the roots matched
	HintsDelivered   int           // hints handed over until the roots matched

	Lost            int // acknowledged writes a quorum read did not return afterwards
	UnderReplicated int // acknowledged writes not held by all N owners afterwards
	FailedLanded    int // failed writes that some owner holds afterwards

	Reads []ReadProbe // one per Config.ReadQuorums entry, measured before the heal
}

// Run executes one scenario.
func Run(ctx context.Context, cfg Config) (Result, error) {
	if err := cfg.normalise(); err != nil {
		return Result{}, err
	}
	var net *chaos.Net
	cl, err := cluster.Start(cluster.Options{Nodes: cfg.Nodes, Config: cfg.Quorum,
		HandoffInterval: -1, NoReadRepair: true,
		Gossip: gossip.Config{Seed: cfg.Seed},
		WrapTransport: func(self string, tr replicate.Transport) replicate.Transport {
			if net == nil {
				net = chaos.New(tr, chaos.Options{Seed: cfg.Seed})
			}
			return net.Transport(self)
		},
		WrapGossip:      func(self string, tr gossip.Transport) gossip.Transport { return net.Gossip(self, tr) },
		WrapAntiEntropy: func(self string, p antientropy.Peer) antientropy.Peer { return net.AntiEntropy(self, p) },
	})
	if err != nil {
		return Result{}, err
	}
	defer cl.Close()
	s := newSim(cfg, cl, net)
	return s.run(ctx)
}

type sim struct {
	cfg Config
	cl  *cluster.Local
	net *chaos.Net
	rng *rand.Rand
	ids []string
	// groups are the partition groups drawn for Config.Split, nil
	// without a partition.
	groups [][]string
	peers  map[string][]string // seeded anti-entropy rotation per node
	next   map[string]int
	start  time.Time
	res    Result
	acked  []ingest.Event
	fail   []ingest.Event
	// tallies while converging
	pulled, pushed int
}

func newSim(cfg Config, cl *cluster.Local, net *chaos.Net) *sim {
	s := &sim{cfg: cfg, cl: cl, net: net, rng: rand.New(rand.NewSource(cfg.Seed)),
		peers: map[string][]string{}, next: map[string]int{}}
	for _, n := range cl.Nodes {
		s.ids = append(s.ids, n.ID)
	}
	for _, id := range s.ids {
		var ps []string
		for _, p := range s.ids {
			if p != id && len(cl.Node(id).AE.SharedTiles(p)) > 0 {
				ps = append(ps, p)
			}
		}
		if len(ps) > 0 {
			k := s.rng.Intn(len(ps))
			ps = append(ps[k:], ps[:k]...)
		}
		s.peers[id] = ps
	}
	s.res.Seed = cfg.Seed
	return s
}

func (s *sim) logf(format string, args ...any) {
	if s.cfg.Timeline == nil {
		return
	}
	fmt.Fprintf(s.cfg.Timeline, "  %7.3fs  %s\n", time.Since(s.start).Seconds(), fmt.Sprintf(format, args...))
}

func (s *sim) run(ctx context.Context) (Result, error) {
	s.start = time.Now()
	crashAt := s.drawChoices()
	s.writeHealthy(ctx)
	s.writeSplit(ctx, crashAt)
	if len(s.cfg.ReadQuorums) > 0 {
		s.probeReads(ctx, s.groups)
	}
	s.heal()
	s.converge(ctx)
	s.verify(ctx)
	s.logf("verify: %d acknowledged writes, %d lost, %d under-replicated; %d of %d failed writes landed anyway",
		s.res.Acked, s.res.Lost, s.res.UnderReplicated, s.res.FailedLanded, s.res.Failed)
	if !s.res.Converged {
		return s.res, fmt.Errorf("seed %d: not converged after %d rounds", s.cfg.Seed, s.res.Rounds)
	}
	return s.res, nil
}

// drawChoices makes the seeded choices, all before any traffic: the
// partition groups, then the node to crash. It returns the index of the
// write before which that node crashes, or -1 without a crash.
func (s *sim) drawChoices() (crashAt int) {
	if len(s.cfg.Split) > 0 {
		perm := s.rng.Perm(len(s.ids))
		at := 0
		for _, k := range s.cfg.Split {
			g := make([]string, 0, k)
			for _, p := range perm[at : at+k] {
				g = append(g, s.ids[p])
			}
			sort.Strings(g)
			s.groups = append(s.groups, g)
			s.res.Groups = append(s.res.Groups, Side{Nodes: g})
			at += k
		}
	}
	if !s.cfg.Crash {
		return -1
	}
	s.res.Crashed = s.ids[s.rng.Intn(len(s.ids))]
	return s.cfg.Healthy + (len(s.cfg.Events)-s.cfg.Healthy)/2
}

// writeHealthy is phase 1: the first Healthy events through a seeded
// coordinator, with a round every RoundEvery writes.
func (s *sim) writeHealthy(ctx context.Context) {
	for i, ev := range s.cfg.Events[:s.cfg.Healthy] {
		s.write(ctx, s.ids[s.rng.Intn(len(s.ids))], ev)
		s.maybeRound(ctx, i)
	}
	s.logf("healthy: %d writes, %d acknowledged", s.cfg.Healthy, s.res.Acked)
}

// writeSplit is phase 2: it partitions the cluster (if Split is set) and
// writes the remaining events through a live node of each side in turn,
// crashing the chosen node before write crashAt.
func (s *sim) writeSplit(ctx context.Context, crashAt int) {
	if len(s.groups) > 0 {
		s.net.Partition(s.groups...)
		s.logf("split %s", fmtGroups(s.groups))
	}
	for i, ev := range s.cfg.Events[s.cfg.Healthy:] {
		if s.cfg.Healthy+i == crashAt {
			s.net.Crash(s.res.Crashed)
			s.logf("crash %s", s.res.Crashed)
		}
		side, live := s.writeSide(i)
		ok := s.write(ctx, live[s.rng.Intn(len(live))], ev)
		if side >= 0 {
			if ok {
				s.res.Groups[side].Acked++
			} else {
				s.res.Groups[side].Failed++
			}
		}
		s.maybeRound(ctx, i)
	}
	for _, g := range s.res.Groups {
		s.logf("divergent writes on %s: %d acknowledged, %d failed", fmtGroups([][]string{g.Nodes}), g.Acked, g.Failed)
	}
	if len(s.groups) == 0 {
		s.logf("writes: %d acknowledged, %d failed", s.res.Acked, s.res.Failed)
	}
}

// writeSide picks the side that takes split write i and its live nodes:
// the groups take turns, and a side whose only node crashed passes its turn
// to the next. Without a partition the side is -1 and every live node
// coordinates.
func (s *sim) writeSide(i int) (side int, live []string) {
	if len(s.groups) == 0 {
		return -1, s.live(s.ids)
	}
	side = i % len(s.groups)
	live = s.live(s.groups[side])
	if len(live) == 0 {
		side = (side + 1) % len(s.groups)
		live = s.live(s.groups[side])
	}
	return side, live
}

// maybeRound runs a protocol round after every RoundEvery-th write of a
// phase (i counts from 0).
func (s *sim) maybeRound(ctx context.Context, i int) {
	if (i+1)%s.cfg.RoundEvery == 0 {
		s.round(ctx)
	}
}

// heal is phase 3: once every write's puts have finished, the partition
// ends and the crashed node restarts as an empty in-memory process would
// (no records, no hints, a blank gossip view). It then measures how far
// the replicas diverged.
func (s *sim) heal() {
	s.cl.Gate.Wait()
	s.net.Heal()
	if c := s.res.Crashed; c != "" {
		n := s.cl.Node(c)
		s.net.Restart(c)
		n.Store.Reset()
		n.Gossip.Restart()
		for _, t := range n.Coord.Hints.Targets() {
			n.Coord.Hints.Forget(t)
		}
	}
	s.res.DivergentEvents = s.divergent()
	s.res.DivergentPairs, s.res.Pairs = s.rootMismatches()
	msg := "heal"
	if s.res.Crashed != "" {
		msg += fmt.Sprintf(", restart %s with an empty store", s.res.Crashed)
	}
	s.logf("%s: %d of %d written events differ across their owners; roots differ on %d of %d pairs",
		msg, s.res.DivergentEvents, s.res.Writes, s.res.DivergentPairs, s.res.Pairs)
}

// converge is phase 4: rounds run until every pair's roots match and every
// node sees every node alive, or MaxRounds pass. The anti-entropy and hint
// totals are taken at the round the roots first match.
func (s *sim) converge(ctx context.Context) {
	hintsBefore := s.hintsDelivered()
	s.pulled, s.pushed = 0, 0
	alive := s.allAlive()
	mismatched := s.res.DivergentPairs
	var spent time.Duration
	for r := 1; (mismatched > 0 || !alive) && r <= s.cfg.MaxRounds; r++ {
		t0 := time.Now()
		s.round(ctx)
		spent += time.Since(t0)
		if !alive && s.allAlive() {
			alive = true
			s.res.MembershipRounds = r
			s.logf("round %d: every node sees every node alive", r)
		}
		if mismatched > 0 {
			mismatched, _ = s.rootMismatches()
			s.logf("round %d: roots differ on %d of %d pairs", r, mismatched, s.res.Pairs)
			if mismatched == 0 {
				s.res.Rounds, s.res.Converge = r, spent
				s.res.Pulled, s.res.Pushed = s.pulled, s.pushed
				s.res.HintsDelivered = s.hintsDelivered() - hintsBefore
			}
		}
	}
	s.res.Converged = mismatched == 0
	if s.res.Converged {
		s.logf("roots match on all %d pairs after %d rounds, %.3fs", s.res.Pairs, s.res.Rounds, s.res.Converge.Seconds())
	} else {
		s.res.Rounds, s.res.Converge = s.cfg.MaxRounds, spent
		s.logf("roots still differ on %d pairs after %d rounds", mismatched, s.cfg.MaxRounds)
	}
	if !alive {
		s.res.MembershipRounds = -1
	}
}

func (s *sim) write(ctx context.Context, coord string, ev ingest.Event) bool {
	s.res.Writes++
	_, err := s.cl.Client.WriteEvent(ctx, s.cl.Node(coord).URL, ev)
	if err != nil {
		s.res.Failed++
		s.fail = append(s.fail, ev)
		return false
	}
	s.res.Acked++
	s.acked = append(s.acked, ev)
	return true
}

func (s *sim) live(ids []string) []string {
	var out []string
	for _, id := range ids {
		if !s.net.IsCrashed(id) {
			out = append(out, id)
		}
	}
	return out
}

// round runs one protocol round on every live node, after every write's
// puts have finished.
func (s *sim) round(ctx context.Context) {
	s.cl.Gate.Wait()
	live := s.live(s.ids)
	for _, id := range live {
		s.cl.Node(id).Gossip.Tick(ctx)
	}
	for _, id := range live {
		s.cl.Node(id).Coord.DeliverHints(ctx)
	}
	for _, id := range live {
		n := s.cl.Node(id)
		peer := s.nextPeer(id)
		if peer == "" {
			continue
		}
		r, _ := n.AE.Sync(ctx, n.AEPeer, peer)
		s.pulled += len(r.Pulled)
		s.pushed += len(r.Pushed)
	}
}

// nextPeer is the next co-replica in id's rotation that id's gossip view
// does not hold dead.
func (s *sim) nextPeer(id string) string {
	ps := s.peers[id]
	g := s.cl.Node(id).Gossip
	for k := 0; k < len(ps); k++ {
		p := ps[s.next[id]%len(ps)]
		s.next[id]++
		if m, ok := g.Member(p); ok && m.State != gossip.Dead {
			return p
		}
	}
	return ""
}

func (s *sim) allAlive() bool {
	for _, n := range s.cl.Nodes {
		for _, m := range n.Gossip.Members() {
			if m.State != gossip.Alive {
				return false
			}
		}
	}
	return true
}

func (s *sim) hintsDelivered() int {
	d := 0
	for _, n := range s.cl.Nodes {
		d += n.Coord.Hints.Stats().Delivered
	}
	return d
}

// divergent counts written events whose N owners do not all hold the same
// version from the same origin.
func (s *sim) divergent() int {
	d := 0
	for _, evs := range [][]ingest.Event{s.acked, s.fail} {
		for _, ev := range evs {
			var first string
			for i, o := range s.cl.Ring.Owners(string(ev.Tile), s.cfg.Quorum.N) {
				key := "missing"
				if r, ok := s.cl.Node(o).Store.Get(ev.ID); ok {
					key = fmt.Sprintf("%d|%s", r.Event.Updated, r.Origin)
				}
				if i == 0 {
					first = key
				} else if key != first {
					d++
					break
				}
			}
		}
	}
	return d
}

// rootMismatches compares, for every pair of nodes that share tiles, the
// two Merkle roots over those tiles.
func (s *sim) rootMismatches() (differ, pairs int) {
	for i, a := range s.ids {
		for _, b := range s.ids[i+1:] {
			na, nb := s.cl.Node(a), s.cl.Node(b)
			if len(na.AE.SharedTiles(b)) == 0 {
				continue
			}
			pairs++
			if na.AE.Tree(b).Root() != nb.AE.Tree(a).Root() {
				differ++
			}
		}
	}
	return differ, pairs
}

// verify reads every acknowledged write through a quorum read, rotating
// over the nodes, and checks every owner's copy.
func (s *sim) verify(ctx context.Context) {
	for i, ev := range s.acked {
		n := s.cl.Nodes[i%len(s.cl.Nodes)]
		rr, err := s.cl.Client.ReadEvent(ctx, n.URL, ev.Tile, ev.ID)
		if err != nil || !rr.Found || rr.Record.Event.Updated < ev.Updated {
			s.res.Lost++
		}
		for _, o := range s.cl.Ring.Owners(string(ev.Tile), s.cfg.Quorum.N) {
			if r, ok := s.cl.Node(o).Store.Get(ev.ID); !ok || r.Event.Updated < ev.Updated {
				s.res.UnderReplicated++
				break
			}
		}
	}
	for _, ev := range s.fail {
		for _, o := range s.cl.Ring.Owners(string(ev.Tile), s.cfg.Quorum.N) {
			if _, ok := s.cl.Node(o).Store.Get(ev.ID); ok {
				s.res.FailedLanded++
				break
			}
		}
	}
}

func fmtGroups(groups [][]string) string {
	parts := make([]string, len(groups))
	for i, g := range groups {
		parts[i] = "{" + strings.Join(g, ",") + "}"
	}
	return strings.Join(parts, " | ")
}

// ParseSplit reads a partition such as "2/3" into group sizes.
func ParseSplit(s string) ([]int, error) {
	if s == "" || s == "none" {
		return nil, nil
	}
	var out []int
	for _, p := range strings.Split(s, "/") {
		var k int
		if _, err := fmt.Sscanf(p, "%d", &k); err != nil || k < 1 || fmt.Sprint(k) != p {
			return nil, fmt.Errorf("bad partition %q: want sizes like 2/3", s)
		}
		out = append(out, k)
	}
	return out, nil
}
