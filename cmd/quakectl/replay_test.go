package main

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/AadarshM17/quake-mesh/internal/api"
)

// Three `quakectl serve` processes (N=3, W=2): replay waits for the
// cluster, writes the first 30 events through every node in turn, then,
// with n3 stopped, 10 more through n1 and n2 only. Every write is
// acknowledged, n3 is owed the 10 it missed as hints, and the first 30 are
// on all three nodes.
func TestReplayIntoServeProcesses(t *testing.T) {
	if testing.Short() {
		t.Skip("starts processes")
	}
	addrs := freePorts(t, 3)
	ids := []string{"n1", "n2", "n3"}
	urls := map[string]string{}
	var parts []string
	for i, id := range ids {
		urls[id] = "http://" + addrs[i]
		parts = append(parts, id+"="+urls[id])
	}
	peers := strings.Join(parts, ",")
	procs := map[string]*proc{}
	for i, id := range ids {
		procs[id] = startProc(t, "-id", id, "-addr", addrs[i], "-peers", peers,
			"-gossip-every", "100ms", "-ae-every", "0", "-hint-every", "0", "-timeout", "500ms")
	}

	var out bytes.Buffer
	rep, err := replayCmd([]string{"-peers", peers, "-data", fixturePath, "-count", "30", "-wait", "20s"}, &out)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Acked != 30 || rep.Failed != 0 || rep.PerNode["n1"] != 10 || rep.PerNode["n2"] != 10 || rep.PerNode["n3"] != 10 {
		t.Fatalf("first replay: %+v\n%s", rep, out.String())
	}
	if !strings.HasPrefix(out.String(), "replay events 1-30 of 1000 (origin 2024-01-01 ") ||
		!strings.Contains(out.String(), "through n1,n2,n3: 30 acknowledged, 0 failed") {
		t.Fatalf("output:\n%s", out.String())
	}

	c := api.NewClient(&http.Client{Timeout: 2 * time.Second}, urls)
	ctx := context.Background()
	// Writes past W finish in the background; with N=3 on three nodes every
	// node ends up with every event.
	eventually(t, 10*time.Second, "30 events on every node", func() error {
		for _, id := range ids {
			st, err := c.Status(ctx, urls[id])
			if err != nil {
				return err
			}
			if st.Store.Events != 30 {
				return fmt.Errorf("%s holds %d", id, st.Store.Events)
			}
		}
		return nil
	})

	procs["n3"].stop(t)
	out.Reset()
	rep, err = replayCmd([]string{"-peers", peers, "-data", fixturePath, "-from", "30", "-count", "10", "-through", "n1,n2"}, &out)
	if err != nil {
		t.Fatal(err)
	}
	if rep.From != 30 || rep.To != 40 || rep.Acked != 10 || rep.Failed != 0 || rep.PerNode["n1"] != 5 || rep.PerNode["n2"] != 5 {
		t.Fatalf("second replay: %+v\n%s", rep, out.String())
	}
	if !strings.HasPrefix(out.String(), "replay events 31-40 of 1000") {
		t.Fatalf("output:\n%s", out.String())
	}
	// The put to n3 fails after the client already has W acks, so its
	// hint may land a moment later.
	eventually(t, 5*time.Second, "n1 and n2 hold 40 and owe n3 10", func() error {
		owed := 0
		for _, id := range []string{"n1", "n2"} {
			st, err := c.Status(ctx, urls[id])
			if err != nil {
				return err
			}
			if st.Store.Events != 40 {
				return fmt.Errorf("%s holds %d, want 40", id, st.Store.Events)
			}
			owed += st.Hints.ByTarget["n3"]
		}
		if owed != 10 {
			return fmt.Errorf("hints for n3: %d, want 10", owed)
		}
		return nil
	})

	// With n3 down, writing through it fails and is counted, not fatal.
	out.Reset()
	rep, err = replayCmd([]string{"-peers", peers, "-data", fixturePath, "-from", "40", "-count", "2", "-through", "n3", "-timeout", "500ms"}, &out)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Acked != 0 || rep.Failed != 2 || !strings.Contains(out.String(), "first failure: ") {
		t.Fatalf("replay through a stopped node: %+v\n%s", rep, out.String())
	}
	procs["n1"].stop(t)
	procs["n2"].stop(t)
}

func TestReplayFlags(t *testing.T) {
	var out bytes.Buffer
	peers := "n1=http://127.0.0.1:1"
	for _, args := range [][]string{
		{"-peers", ""},
		{"-peers", peers, "-through", "n9"},
		{"-peers", peers, "-through", ","},
		{"-peers", peers, "-data", fixturePath, "-from", "1001"},
		{"-peers", peers, "-data", fixturePath, "-from", "-1"},
		{"-peers", peers, "-data", fixturePath, "-count", "-1"},
		{"-peers", peers, "-data", fixturePath, "-wait", "200ms"},
	} {
		if _, err := replayCmd(args, &out); err == nil {
			t.Errorf("replay %v: no error", args)
		}
	}
	// Past the end: nothing to write, nothing sent.
	rep, err := replayCmd([]string{"-peers", peers, "-data", fixturePath, "-from", "1000"}, &out)
	if err != nil || rep.Acked != 0 || rep.Failed != 0 || rep.From != 1000 || rep.To != 1000 {
		t.Fatalf("replay -from 1000: %+v, %v", rep, err)
	}
}
