package chaos

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/AadarshM17/quake-mesh/internal/cluster"
	"github.com/AadarshM17/quake-mesh/internal/gossip"
	"github.com/AadarshM17/quake-mesh/internal/replicate"
)

// Bounds asserted for every seed, in cluster rounds after the crash or the
// restart (every live node ticks once per round, n1 first). They are the
// measured maxima over seeds 1-20 with the default SuspectRounds of 3, so a
// change that slows detection fails the test. By construction each live
// node probes n3 at least once in any 7 consecutive rounds (round-robin over
// 4 targets, reshuffled per pass), so the first suspicion cannot take longer
// than that.
const (
	maxRoundsToSuspect = 4
	maxRoundsToDead    = 7
	maxRoundsToRejoin  = 4
)

func startGossipCluster(t *testing.T, opts Options) (*cluster.Local, *Net) {
	t.Helper()
	var net *Net
	wrap := func() *Net {
		if net == nil {
			net = New(nil, opts)
		}
		return net
	}
	cl, err := cluster.Start(cluster.Options{Nodes: 5, Config: replicate.DefaultConfig, HandoffInterval: -1,
		Gossip: gossip.Config{Seed: opts.Seed},
		WrapTransport: func(self string, tr replicate.Transport) replicate.Transport {
			wrap().inner = tr
			return net.Transport(self)
		},
		WrapGossip: func(self string, tr gossip.Transport) gossip.Transport { return wrap().Gossip(self, tr) },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return cl, net
}

// gossipRound ticks every node that is not crashed, in id order.
func gossipRound(cl *cluster.Local, net *Net) {
	for _, n := range cl.Nodes {
		if !net.IsCrashed(n.ID) {
			n.Gossip.Tick(context.Background())
		}
	}
}

// views returns how every node not in skip sees target.
func views(cl *cluster.Local, target string, skip map[string]bool) map[string]gossip.Member {
	out := map[string]gossip.Member{}
	for _, n := range cl.Nodes {
		if !skip[n.ID] {
			out[n.ID], _ = n.Gossip.Member(target)
		}
	}
	return out
}

type crashRun struct {
	toSuspect, toDead, toRejoin int
	deadInc, rejoinInc          uint64
	timeline                    []string
}

// crashAndRestart runs a 5-node HTTP cluster for 10 healthy rounds, crashes
// n3, runs until every live node has it dead, then restarts n3 with a blank
// gossip state and runs until every node, n3 included, has it alive.
func crashAndRestart(t *testing.T, seed int64) crashRun {
	cl, net := startGossipCluster(t, Options{Seed: seed})
	for r := 0; r < 10; r++ {
		gossipRound(cl, net)
	}
	for _, n := range cl.Nodes {
		for _, m := range n.Gossip.Members() {
			if m.State != gossip.Alive || m.Incarnation != 0 {
				t.Fatalf("seed %d: before the crash %s sees %+v", seed, n.ID, m)
			}
		}
	}
	var run crashRun
	net.Crash("n3")
	skip := map[string]bool{"n3": true}
	for r := 1; r <= 30 && run.toDead == 0; r++ {
		gossipRound(cl, net)
		v := views(cl, "n3", skip)
		dead := 0
		var line []string
		for _, id := range []string{"n1", "n2", "n4", "n5"} {
			m := v[id]
			line = append(line, id+":"+m.State.String())
			if m.State == gossip.Suspect && run.toSuspect == 0 {
				run.toSuspect = r
			}
			if m.State == gossip.Dead {
				dead++
				run.deadInc = m.Incarnation
			}
		}
		run.timeline = append(run.timeline, fmt.Sprintf("r%d %s", r, strings.Join(line, " ")))
		if dead == 4 {
			run.toDead = r
		}
	}
	if run.toSuspect == 0 || run.toDead == 0 {
		t.Fatalf("seed %d: n3 suspect at round %d, dead at round %d\n%s", seed, run.toSuspect, run.toDead, strings.Join(run.timeline, "\n"))
	}
	net.Restart("n3")
	cl.Node("n3").Gossip.Restart()
	for r := 1; r <= 30 && run.toRejoin == 0; r++ {
		gossipRound(cl, net)
		v := views(cl, "n3", nil)
		alive := 0
		for _, m := range v {
			if m.State == gossip.Alive && m.Incarnation > run.deadInc {
				alive++
				run.rejoinInc = m.Incarnation
			}
		}
		if alive == 5 {
			run.toRejoin = r
		}
	}
	if run.toRejoin == 0 {
		t.Fatalf("seed %d: n3 not alive everywhere 30 rounds after restart", seed)
	}
	// The API reports the same view: n3 alive at the new incarnation.
	for _, n := range cl.Nodes {
		st, err := cl.Client.Status(context.Background(), n.URL)
		if err != nil {
			t.Fatal(err)
		}
		if len(st.Membership) != 5 || st.Membership[2] != (gossip.Member{ID: "n3", State: gossip.Alive, Incarnation: run.rejoinInc}) {
			t.Fatalf("seed %d: %s status membership %+v", seed, n.ID, st.Membership)
		}
	}
	// Nobody else was ever suspected.
	for _, n := range cl.Nodes {
		for _, m := range n.Gossip.Members() {
			if m.ID != "n3" && (m.State != gossip.Alive || m.Incarnation != 0) {
				t.Fatalf("seed %d: %s sees %+v", seed, n.ID, m)
			}
		}
	}
	return run
}

// The issue's acceptance test: over the HTTP API, a crashed node is marked
// suspect and then dead within a stated number of rounds, and after a restart
// it refutes with a higher incarnation and is alive on every node again.
func TestGossipDetectsCrashAndRejoin(t *testing.T) {
	worst := crashRun{}
	for seed := int64(1); seed <= 20; seed++ {
		run := crashAndRestart(t, seed)
		if seed == 7 {
			t.Logf("seed 7 after the crash:\n%s", strings.Join(run.timeline, "\n"))
		}
		t.Logf("seed %2d: suspect after %d rounds, dead everywhere after %d, rejoined after %d (incarnation %d -> %d)",
			seed, run.toSuspect, run.toDead, run.toRejoin, run.deadInc, run.rejoinInc)
		if run.toSuspect > run.toDead {
			t.Errorf("seed %d: dead before suspect", seed)
		}
		if run.toSuspect > maxRoundsToSuspect || run.toDead > maxRoundsToDead || run.toRejoin > maxRoundsToRejoin {
			t.Errorf("seed %d: %d/%d/%d rounds exceed the bounds %d/%d/%d", seed, run.toSuspect, run.toDead, run.toRejoin,
				maxRoundsToSuspect, maxRoundsToDead, maxRoundsToRejoin)
		}
		worst.toSuspect = max(worst.toSuspect, run.toSuspect)
		worst.toDead = max(worst.toDead, run.toDead)
		worst.toRejoin = max(worst.toRejoin, run.toRejoin)
	}
	t.Logf("worst over seeds 1-20: suspect %d, dead %d, rejoin %d rounds", worst.toSuspect, worst.toDead, worst.toRejoin)
}

// The same seed gives the same message log.
func TestGossipSeedRepeats(t *testing.T) {
	logOf := func(seed int64) string {
		cl, net := startGossipCluster(t, Options{Seed: seed, Drop: 0.1})
		for r := 0; r < 15; r++ {
			if r == 5 {
				net.Crash("n2")
			}
			gossipRound(cl, net)
		}
		var b strings.Builder
		for _, e := range net.Log() {
			fmt.Fprintln(&b, e)
		}
		return b.String()
	}
	a, b, c := logOf(4), logOf(4), logOf(5)
	if a != b {
		t.Fatal("seed 4 gave two different gossip logs")
	}
	if a == c {
		t.Fatal("seeds 4 and 5 gave the same gossip log")
	}
}

// With 10% of gossip messages dropped and nobody crashed, live nodes get
// suspected now and then but refute before the suspicion times out.
func TestGossipRefutesFalseSuspicionsUnderLoss(t *testing.T) {
	var suspected, refuted, declared int
	for seed := int64(1); seed <= 10; seed++ {
		cl, net := startGossipCluster(t, Options{Seed: seed, Drop: 0.1})
		for r := 0; r < 50; r++ {
			gossipRound(cl, net)
		}
		for _, n := range cl.Nodes {
			st := n.Gossip.Stats()
			suspected += st.Suspected
			refuted += st.Refuted
			declared += st.Declared
			for _, m := range n.Gossip.Members() {
				if m.State == gossip.Dead {
					t.Errorf("seed %d: %s has %s dead", seed, n.ID, m.ID)
				}
			}
		}
		c := net.Counts()
		if seed == 1 {
			t.Logf("seed 1 messages: %d delivered, %d dropped", c[Deliver], c[Drop])
		}
	}
	t.Logf("seeds 1-10, 50 rounds each: %d suspicions, %d refutations, %d declared dead", suspected, refuted, declared)
	if declared != 0 {
		t.Errorf("%d live members declared dead", declared)
	}
}
