package chaos

import (
	"context"
	"fmt"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AadarshM17/quake-mesh/internal/cluster"
	"github.com/AadarshM17/quake-mesh/internal/gossip"
	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/rebalance"
	"github.com/AadarshM17/quake-mesh/internal/replay"
	"github.com/AadarshM17/quake-mesh/internal/replicate"
)

// allSee reports whether every live node's gossip view has id in state.
func allSee(cl *cluster.Local, net *Net, id string, state gossip.State) bool {
	for _, n := range cl.Nodes {
		if net.IsCrashed(n.ID) {
			continue
		}
		if m, ok := n.Gossip.Member(id); !ok || m.State != state {
			return false
		}
	}
	return true
}

type membershipRun struct {
	join, leave                 rebalance.Report
	joinRounds, deadRounds      int
	joinWritesAt, leaveWritesAt [2]int64 // writes finished when each rebalance began and ended
	replayed                    replay.Report
}

// replayWithJoinAndLeave replays the 1,000-event extract into a 5-node HTTP
// cluster through the tile's first live owner, with hinted handoff and read
// repair off so only the rebalance can move data. After write 300 a sixth
// node n6 starts; once gossip has it alive everywhere, the ring is
// rebalanced from n1's view while writes 300 onward run. After write 600 n3
// crashes; once gossip has it dead everywhere the ring is rebalanced again
// while writes 800 onward run.
func replayWithJoinAndLeave(t *testing.T, seed int64) (*cluster.Local, []ingest.Event, membershipRun) {
	t.Helper()
	evs, _, err := replay.Load(fixture)
	if err != nil {
		t.Fatal(err)
	}
	var net *Net
	cl, err := cluster.Start(cluster.Options{Nodes: 5, Config: replicate.DefaultConfig,
		HandoffInterval: -1, NoReadRepair: true, Gossip: gossip.Config{Seed: seed},
		WrapTransport: func(self string, tr replicate.Transport) replicate.Transport {
			if net == nil {
				net = New(tr, Options{Seed: seed, Delay: 0.1, MaxDelay: 10 * time.Millisecond})
			}
			return net.Transport(self)
		},
		WrapGossip: func(self string, tr gossip.Transport) gossip.Transport { return net.Gossip(self, tr) },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	ctx := context.Background()

	index := make(map[string]int, len(evs))
	for i, ev := range evs {
		index[ev.ID] = i
	}
	joinStarted, crashed, leaveStarted := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var done atomic.Int64
	var below [3]atomic.Int64 // writes finished with index < 300, < 600, < 800
	write := func(ctx context.Context, _ string, ev ingest.Event) error {
		i := index[ev.ID]
		switch {
		case i >= 800:
			<-leaveStarted
		case i >= 600:
			<-crashed
		case i >= 300:
			<-joinStarted
		}
		defer func() {
			done.Add(1)
			for k, lim := range []int{300, 600, 800} {
				if i < lim {
					below[k].Add(1)
				}
			}
		}()
		for _, o := range cl.Ring.Owners(string(ev.Tile), 3) {
			if !net.IsCrashed(o) {
				_, err := cl.Client.WriteEvent(ctx, cl.Node(o).URL, ev)
				return err
			}
		}
		return fmt.Errorf("%s: every owner crashed", ev.ID)
	}

	var run membershipRun
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		run.replayed = replay.Run(ctx, evs, cl.Ring, 4, write)
	}()

	wait := func(k int, n int64) {
		for below[k].Load() < n {
			gossipRound(cl, net) // keep the protocol running while waiting
		}
	}
	waitDone := func(n int64) {
		for done.Load() < n {
			runtime.Gosched()
		}
	}
	// Join.
	wait(0, 300)
	if _, err := cl.AddNode(); err != nil {
		t.Fatal(err)
	}
	for run.joinRounds = 1; run.joinRounds <= 30; run.joinRounds++ {
		gossipRound(cl, net)
		if allSee(cl, net, "n6", gossip.Alive) {
			break
		}
	}
	if !allSee(cl, net, "n6", gossip.Alive) {
		t.Fatal("n6 not alive everywhere after 30 rounds")
	}
	close(joinStarted)
	// Switch the ring with writes in flight: some of the resumed writes
	// have finished, others picked their owners from the old ring.
	waitDone(done.Load() + 20)
	run.joinWritesAt[0] = done.Load()
	run.join, err = cl.Rebalance(ctx, "n1")
	run.joinWritesAt[1] = done.Load()
	if err != nil {
		t.Fatalf("join rebalance: %v", err)
	}

	// Leave: n3 crashes and gossip declares it dead.
	wait(1, 600)
	net.Crash("n3")
	close(crashed)
	for run.deadRounds = 1; run.deadRounds <= 30; run.deadRounds++ {
		gossipRound(cl, net)
		if allSee(cl, net, "n3", gossip.Dead) {
			break
		}
	}
	if !allSee(cl, net, "n3", gossip.Dead) {
		t.Fatal("n3 not dead everywhere after 30 rounds")
	}
	close(leaveStarted)
	waitDone(done.Load() + 20)
	run.leaveWritesAt[0] = done.Load()
	run.leave, err = cl.Rebalance(ctx, "n1")
	run.leaveWritesAt[1] = done.Load()
	if err != nil {
		t.Fatalf("leave rebalance: %v", err)
	}
	wg.Wait()
	// Let the background third put of the last writes finish.
	cl.Gate.Wait()
	return cl, evs, run
}

// The issue's acceptance test: a node joins and another one leaves while
// the extract is being replayed, and afterwards every event has exactly N=3
// copies, all on its current owners, with nothing left on nodes that lost
// a tile.
func TestRebalanceDuringReplayKeepsNCopiesOnOwners(t *testing.T) {
	for _, seed := range []int64{1, 2, 3} {
		cl, evs, run := replayWithJoinAndLeave(t, seed)
		if run.replayed.Failed != 0 {
			t.Fatalf("seed %d: %d writes failed: %v", seed, run.replayed.Failed, run.replayed.Errors[0])
		}
		if fmt.Sprint(run.join.Added, run.join.Removed, run.leave.Added, run.leave.Removed) != "[n6] [] [] [n3]" {
			t.Fatalf("seed %d: join %+v leave %+v", seed, run.join, run.leave)
		}
		if fmt.Sprint(cl.Ring.Members()) != "[n1 n2 n4 n5 n6]" {
			t.Fatalf("seed %d: ring %v", seed, cl.Ring.Members())
		}
		live := []string{"n1", "n2", "n4", "n5", "n6"}
		extra := 0
		for _, ev := range evs {
			owners := cl.Ring.Owners(string(ev.Tile), 3)
			sort.Strings(owners)
			var on []string
			for _, id := range live {
				if r, ok := cl.Node(id).Store.Get(ev.ID); ok && r.Event.Updated >= ev.Updated {
					on = append(on, id)
				}
			}
			if fmt.Sprint(on) != fmt.Sprint(owners) {
				t.Fatalf("seed %d: %s held by %v, owners %v", seed, ev.ID, on, owners)
			}
			extra += len(on) - 3
		}
		// Quorum reads through every live node in turn return each event.
		for i, ev := range evs {
			res, err := cl.Client.ReadEvent(context.Background(), cl.Node(live[i%len(live)]).URL, ev.Tile, ev.ID)
			if err != nil || !res.Found || res.Record.Event.Updated != ev.Updated {
				t.Fatalf("seed %d: read %s: %+v %v", seed, ev.ID, res, err)
			}
		}
		st, err := cl.Client.Status(context.Background(), cl.Node("n2").URL)
		if err != nil {
			t.Fatal(err)
		}
		want := rebalance.Stats{Changes: 2, MovedTiles: run.join.MovedTiles + run.leave.MovedTiles,
			Sent: run.join.Sent + run.leave.Sent, Dropped: run.join.Dropped + run.leave.Dropped}
		if st.Rebalance == nil || *st.Rebalance != want {
			t.Fatalf("seed %d: status rebalance %+v, want %+v", seed, st.Rebalance, want)
		}
		if len(st.Members) != 5 {
			t.Fatalf("seed %d: status members %v", seed, st.Members)
		}
		for _, r := range []struct {
			name string
			rep  rebalance.Report
			at   [2]int64
		}{{"join n6", run.join, run.joinWritesAt}, {"leave n3", run.leave, run.leaveWritesAt}} {
			t.Logf("seed %d %s: moved %d of %d tiles (%d with data), sent %d, dropped %d, failed %d, hints dropped %d, %v; writes done %d -> %d",
				seed, r.name, r.rep.MovedTiles, r.rep.Tiles, r.rep.DataTiles, r.rep.Sent, r.rep.Dropped, r.rep.Failed, r.rep.HintsGone,
				r.rep.Elapsed.Round(1e6), r.at[0], r.at[1])
		}
		t.Logf("seed %d: n6 alive everywhere after %d gossip rounds, n3 dead everywhere after %d; %d writes, 0 failed; every event on exactly its 3 owners (extra copies %d)",
			seed, run.joinRounds, run.deadRounds, run.replayed.Events, extra)
	}
}
