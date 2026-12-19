package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/AadarshM17/quake-mesh/internal/api"
	"github.com/AadarshM17/quake-mesh/internal/cluster"
	"github.com/AadarshM17/quake-mesh/internal/gossip"
	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/replay"
	"github.com/AadarshM17/quake-mesh/internal/replicate"
	"github.com/AadarshM17/quake-mesh/internal/store"
)

// fixedStatuses is a five-node cluster state: n5 is down and n4 and n2
// suspect it, n3 holds hints for n5, n1 and n2 hold one for n4.
func fixedStatuses() (map[string]string, map[string]api.Status, map[string]error) {
	peers := map[string]string{
		"n1": "http://n1:7001", "n2": "http://n2:7001", "n3": "http://n3:7001",
		"n4": "http://n4:7001", "n5": "http://n5:7001",
	}
	own := map[string]api.TileShare{
		"n1": {Primary: 13012, Owned: 38880}, "n2": {Primary: 15145, Owned: 40001},
		"n3": {Primary: 11952, Owned: 37110}, "n4": {Primary: 12500, Owned: 39000},
		"n5": {Primary: 12191, Owned: 39409},
	}
	members := func(n5 gossip.State) []gossip.Member {
		return []gossip.Member{{ID: "n1"}, {ID: "n2"}, {ID: "n3"}, {ID: "n4"}, {ID: "n5", State: n5, Incarnation: 2}}
	}
	cfg := replicate.Config{N: 3, W: 2, R: 2}
	st := func(id string, events int, n5 gossip.State, hints map[string]int) api.Status {
		return api.Status{Node: id, Members: []string{"n1", "n2", "n3", "n4", "n5"}, Config: cfg,
			Store: store.Stats{Events: events}, PrimaryTiles: own[id].Primary, RingVersion: 1, Ownership: own,
			Membership: members(n5), Hints: &replicate.HintStats{ByTarget: hints}}
	}
	statuses := map[string]api.Status{
		"n1": st("n1", 1612, gossip.Alive, map[string]int{"n4": 1}),
		"n2": st("n2", 1840, gossip.Suspect, map[string]int{"n4": 1}),
		"n3": st("n3", 1503, gossip.Alive, map[string]int{"n5": 7}),
		"n4": st("n4", 1501, gossip.Suspect, nil),
	}
	errs := map[string]error{"n5": errors.New("dial tcp n5:7001: connect: connection refused")}
	return peers, statuses, errs
}

func fixedPairs() []pairRoot {
	var ps []pairRoot
	ids := []string{"n1", "n2", "n3", "n4", "n5"}
	for i := range ids {
		for j := i + 1; j < len(ids); j++ {
			p := pairRoot{A: ids[i], B: ids[j], RootA: 0xabc, RootB: 0xabc}
			if ids[j] == "n5" {
				p = pairRoot{A: ids[i], B: ids[j], Err: "node down"}
			}
			ps = append(ps, p)
		}
	}
	ps[5].RootB = 0xdef // n2-n4
	return ps
}

const wantTop = `quake-mesh top  2026-12-19 09:30:00Z  ring v1 (from n1)  N=3 W=2 R=2

RING OWNERSHIP  primary tiles of 64,800; owned = tiles held as one of N replicas
  n1   ██████████████████████████░░░░  13,012  20.1%   owned  38,880
  n2   ██████████████████████████████  15,145  23.4%   owned  40,001
  n3   ████████████████████████░░░░░░  11,952  18.4%   owned  37,110
  n4   █████████████████████████░░░░░  12,500  19.3%   owned  39,000
  n5   ████████████████████████░░░░░░  12,191  18.8%   owned  39,409

NODES
  node state      events   lag  address
  n1   alive       1,612     0  http://n1:7001
  n2   alive       1,840     0  http://n2:7001
  n3   alive       1,503     0  http://n3:7001
  n4   alive       1,501     2  http://n4:7001
  n5   suspect         -     7  http://n5:7001  (dial tcp n5:7001: connect: connection refused)

MERKLE  5/10 pairs agree; differ: n2-n4; no answer: n1-n5 n2-n5 n3-n5 n4-n5
lag = writes acknowledged by the cluster that the node has not received (hints other nodes hold for it)
`

// TestRenderTopFixedCluster renders a fixed cluster state and compares the
// frame line by line.
func TestRenderTopFixedCluster(t *testing.T) {
	peers, statuses, errs := fixedStatuses()
	v := summarize(time.Date(2026, 12, 19, 9, 30, 0, 0, time.UTC), peers, statuses, errs, fixedPairs())
	var b strings.Builder
	renderTop(&b, v)
	got, want := strings.Split(b.String(), "\n"), strings.Split(wantTop, "\n")
	for i := 0; i < len(got) || i < len(want); i++ {
		var g, w string
		if i < len(got) {
			g = got[i]
		}
		if i < len(want) {
			w = want[i]
		}
		if g != w {
			t.Errorf("line %d:\n got %q\nwant %q", i+1, g, w)
		}
	}
}

func TestSummarizeStateVotesAndLag(t *testing.T) {
	peers, statuses, errs := fixedStatuses()
	v := summarize(time.Time{}, peers, statuses, errs, nil)
	want := map[string]nodeView{
		"n4": {State: "alive", Events: 1501, Lag: 2},
		"n5": {State: "suspect", Lag: 7},
	}
	for _, n := range v.Nodes {
		w, ok := want[n.ID]
		if !ok {
			continue
		}
		if n.State != w.State || n.Events != w.Events || n.Lag != w.Lag {
			t.Errorf("%s: %+v, want %+v", n.ID, n, w)
		}
	}
	// A tie between alive and suspect goes to suspect; a node nobody
	// reports on and that does not answer is down.
	delete(statuses, "n1")
	delete(statuses, "n3")
	delete(statuses, "n4") // left: n2, which says suspect
	statuses["n2"] = api.Status{Node: "n2", Membership: []gossip.Member{{ID: "n5", State: gossip.Alive}}}
	statuses["n3"] = api.Status{Node: "n3", Membership: []gossip.Member{{ID: "n5", State: gossip.Suspect}}}
	v = summarize(time.Time{}, peers, statuses, errs, nil)
	for _, n := range v.Nodes {
		switch n.ID {
		case "n5":
			if n.State != "suspect" {
				t.Errorf("n5 state %q on a 1-1 tie, want suspect", n.State)
			}
		case "n1":
			if n.State != "down" || n.Err != "no reply" {
				t.Errorf("n1 %+v, want down with no reply", n)
			}
		}
	}
}

const wantStatus = `node n3  ring v1  N=3 W=2 R=2
store: 1,503 events, 0 tiles, 0 aliases
primary for 11,952 of 64,800 tiles (18.4%)

member  primary  owned   state
n1       13,012  38,880  alive (inc 0)
n2       15,145  40,001  alive (inc 0)
n3       11,952  37,110  alive (inc 0)
n4       12,500  39,000  alive (inc 0)
n5       12,191  39,409  alive (inc 2)

hints: 0 pending (max 0), 0 stored, 0 delivered, 0 dropped (for n5 7)
`

func TestRenderStatusFixedNode(t *testing.T) {
	_, statuses, _ := fixedStatuses()
	var b strings.Builder
	renderStatus(&b, statuses["n3"])
	if b.String() != wantStatus {
		t.Errorf("got\n%s\nwant\n%s", b.String(), wantStatus)
	}
}

func TestCommas(t *testing.T) {
	for n, want := range map[int]string{0: "0", 999: "999", 1000: "1,000", 64800: "64,800", 1234567: "1,234,567", -4500: "-4,500"} {
		if got := commas(n); got != want {
			t.Errorf("commas(%d) = %q, want %q", n, got, want)
		}
	}
}

// TestTopAndStatusOnLiveCluster replays the extract into a 5-node
// in-process cluster, draws one frame of top and prints one status, then
// changes a record on one node only and checks top reports the pairs
// whose Merkle roots now differ.
func TestTopAndStatusOnLiveCluster(t *testing.T) {
	evs, _, err := replay.Load("../../" + defaultData)
	if err != nil {
		t.Fatal(err)
	}
	cl, err := cluster.Start(cluster.Options{Nodes: 5, VNodes: 128, Config: replicate.Config{N: 3, W: 2, R: 2, Timeout: 2 * time.Second}})
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx := context.Background()
	rep := replay.Run(ctx, evs, cl.Ring, 8, func(ctx context.Context, node string, ev ingest.Event) error {
		_, err := cl.Client.WriteEvent(ctx, cl.Node(node).URL, ev)
		return err
	})
	if rep.Failed != 0 {
		t.Fatalf("%d writes failed", rep.Failed)
	}
	eventually(t, 5*time.Second, "3 copies of every event", func() error {
		if c := countCopies(cl, evs); c != 3*len(evs) {
			return fmt.Errorf("%d copies", c)
		}
		return nil
	})
	var peers []string
	for _, n := range cl.Nodes {
		peers = append(peers, n.ID+"="+n.URL)
	}

	var b strings.Builder
	if err := dispatch([]string{"top", "-n", "1", "-timeout", "30s", "-peers", strings.Join(peers, ",")}, &b); err != nil {
		t.Fatal(err)
	}
	frame := b.String()
	if strings.Contains(frame, "\x1b") {
		t.Errorf("-n 1 frame clears the screen")
	}
	if !strings.Contains(frame, "ring v1 (from n1)  N=3 W=2 R=2") || !strings.Contains(frame, "MERKLE  10/10 pairs agree\n") {
		// The footer names the pairs without an answer but not why; ask
		// again and log each pair's error so a failure can be diagnosed.
		pm := map[string]string{}
		for _, n := range cl.Nodes {
			pm[n.ID] = n.URL
		}
		v := collect(ctx, api.NewClient(&http.Client{Timeout: 30 * time.Second}, pm), pm, time.Now())
		for _, p := range v.Pairs {
			if p.Err != "" {
				t.Logf("pair %s-%s: %s", p.A, p.B, p.Err)
			}
		}
		t.Fatalf("frame:\n%s", frame)
	}
	for _, n := range cl.Nodes {
		row := fmt.Sprintf("  %-4s %-8s %8s %5s  %s\n", n.ID, "alive", commas(n.Store.Stats().Events), "0", n.URL)
		if !strings.Contains(frame, row) {
			t.Errorf("no row %q in\n%s", row, frame)
		}
	}

	b.Reset()
	if err := dispatch([]string{"status", "-addr", cl.Node("n2").URL}, &b); err != nil {
		t.Fatal(err)
	}
	st, err := cl.Client.Status(ctx, cl.Node("n2").URL)
	if err != nil {
		t.Fatal(err)
	}
	head := fmt.Sprintf("node n2  ring v1  N=3 W=2 R=2\nstore: %s events", commas(st.Store.Events))
	if !strings.HasPrefix(b.String(), head) || !strings.Contains(b.String(), "anti-entropy: 0 syncs") {
		t.Fatalf("status output:\n%s", b.String())
	}

	// A newer revision of one event, written to its primary only.
	ev := evs[0]
	owners := cl.Ring.Owners(string(ingest.TileOf(ev.Lat, ev.Lon)), 3)
	ev.Updated++
	cl.Node(owners[0]).Store.Put(store.Record{Event: ev, Origin: owners[0]})
	b.Reset()
	if err := dispatch([]string{"top", "-n", "1", "-timeout", "30s", "-peers", strings.Join(peers, ",")}, &b); err != nil {
		t.Fatal(err)
	}
	for _, o := range owners[1:] {
		a, c := owners[0], o
		if c < a {
			a, c = c, a
		}
		if !strings.Contains(b.String(), a+"-"+c) {
			t.Errorf("pair %s-%s not reported as differing:\n%s", a, c, b.String())
		}
	}
	if !strings.Contains(b.String(), "MERKLE  8/10 pairs agree; differ: ") {
		t.Errorf("frame after divergence:\n%s", b.String())
	}
}
