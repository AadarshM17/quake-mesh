package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/AadarshM17/quake-mesh/internal/api"
	"github.com/AadarshM17/quake-mesh/internal/gossip"
	"github.com/AadarshM17/quake-mesh/internal/replay"
)

// clusterEnv names a running cluster for TestExternalCluster, as a
// comma-separated list of node base URLs, e.g. the docker compose one:
//
//	QUAKEMESH_CLUSTER=http://localhost:7001,http://localhost:7002,http://localhost:7003,http://localhost:7004,http://localhost:7005
const clusterEnv = "QUAKEMESH_CLUSTER"

// Against a running multi-process cluster (N=3): once every node sees
// every other alive, write the first 100 events of the extract, each
// through the next node in turn, and quorum-read each through a different
// node. Every event must then be on exactly 3 nodes.
func TestExternalCluster(t *testing.T) {
	list := os.Getenv(clusterEnv)
	if list == "" {
		t.Skip(clusterEnv + " not set")
	}
	urls := strings.Split(list, ",")
	evs, _, err := replay.Load(fixturePath)
	if err != nil {
		t.Fatal(err)
	}
	evs = evs[:100]
	c := api.NewClient(&http.Client{Timeout: 5 * time.Second}, nil)
	ctx := context.Background()
	before := 0
	eventually(t, 60*time.Second, "every node sees every node alive", func() error {
		before = 0
		for _, u := range urls {
			st, err := c.Status(ctx, u)
			if err != nil {
				return err
			}
			if len(st.Members) != len(urls) {
				return fmt.Errorf("%s: members %v", st.Node, st.Members)
			}
			alive := 0
			for _, m := range st.Membership {
				if m.State == gossip.Alive {
					alive++
				}
			}
			if alive != len(urls) {
				return fmt.Errorf("%s: %d of %d alive", st.Node, alive, len(urls))
			}
			before += st.Store.Events
		}
		return nil
	})
	if before != 0 {
		t.Fatalf("cluster already holds %d records; start it fresh", before)
	}
	for i, ev := range evs {
		res, err := c.WriteEvent(ctx, urls[i%len(urls)], ev)
		if err != nil || res.Acks < 2 {
			t.Fatalf("write %s through %s: %+v, %v", ev.ID, urls[i%len(urls)], res, err)
		}
	}
	for i, ev := range evs {
		u := urls[(i+1)%len(urls)]
		got, err := c.ReadEvent(ctx, u, ev.Tile, ev.ID)
		if err != nil || !got.Found || got.Record.Event.Updated != ev.Updated {
			t.Fatalf("read %s through %s: %+v, %v", ev.ID, u, got, err)
		}
	}
	// Writes past W finish in the background; wait for all N copies.
	eventually(t, 10*time.Second, "3 copies of every event", func() error {
		copies := 0
		for _, u := range urls {
			st, err := c.Status(ctx, u)
			if err != nil {
				return err
			}
			copies += st.Store.Events
		}
		if copies != 3*len(evs) {
			return fmt.Errorf("%d copies, want %d", copies, 3*len(evs))
		}
		return nil
	})
}
