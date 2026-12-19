package main

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AadarshM17/quake-mesh/internal/api"
	"github.com/AadarshM17/quake-mesh/internal/gossip"
	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/replay"
	"github.com/AadarshM17/quake-mesh/internal/replicate"
)

// childArgsEnv makes the test binary act as quakectl: TestMain runs the
// arguments it holds (separated by \x1f) instead of the tests, so a test
// can start real serve processes without building the command first.
const childArgsEnv = "QUAKECTL_CHILD_ARGS"

func TestMain(m *testing.M) {
	if args := os.Getenv(childArgsEnv); args != "" {
		if err := dispatch(strings.Split(args, "\x1f"), os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, "quakectl:", err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// lockedBuffer collects a child's output while it runs.
type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// proc is one `quakectl serve` process.
type proc struct {
	cmd *exec.Cmd
	out *lockedBuffer
}

func startProc(t *testing.T, args ...string) *proc {
	t.Helper()
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), childArgsEnv+"="+strings.Join(append([]string{"serve"}, args...), "\x1f"))
	p := &proc{cmd: cmd, out: &lockedBuffer{}}
	cmd.Stdout, cmd.Stderr = p.out, p.out
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	return p
}

// stop sends SIGINT and requires a clean exit.
func (p *proc) stop(t *testing.T) {
	t.Helper()
	if err := p.cmd.Process.Signal(os.Interrupt); err != nil {
		t.Fatal(err)
	}
	if err := p.cmd.Wait(); err != nil {
		t.Fatalf("serve exited with %v\n%s", err, p.out.String())
	}
	if !strings.Contains(p.out.String(), "shutting down") {
		t.Fatalf("no shutdown line:\n%s", p.out.String())
	}
}

func freePorts(t *testing.T, k int) []string {
	t.Helper()
	var addrs []string
	for i := 0; i < k; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addrs = append(addrs, ln.Addr().String())
		defer ln.Close()
	}
	return addrs
}

// eventually retries f every 50ms until it returns nil or d passes.
func eventually(t *testing.T, d time.Duration, what string, f func() error) {
	t.Helper()
	deadline := time.Now().Add(d)
	for {
		err := f()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: %v", what, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// Two `quakectl serve` processes, N=2 W=2: a write through n1 is acked by
// both and n2 holds its own copy. Then n2 stops, a write through n1 misses
// its quorum but is hinted, and n2 restarts with an empty store: the hint
// brings back the second event and anti-entropy the first.
func TestServeReplicatesBetweenProcesses(t *testing.T) {
	if testing.Short() {
		t.Skip("starts processes")
	}
	evs, _, err := replay.Load(fixturePath)
	if err != nil {
		t.Fatal(err)
	}
	a, b := evs[0], evs[1]
	addrs := freePorts(t, 2)
	urls := map[string]string{"n1": "http://" + addrs[0], "n2": "http://" + addrs[1]}
	peers := "n1=" + urls["n1"] + ",n2=" + urls["n2"]
	flags := func(id, addr string) []string {
		return []string{"-id", id, "-addr", addr, "-peers", peers, "-n", "2", "-w", "2", "-r", "2",
			"-gossip-every", "100ms", "-ae-every", "200ms", "-hint-every", "50ms", "-timeout", "500ms"}
	}
	n1 := startProc(t, flags("n1", addrs[0])...)
	n2 := startProc(t, flags("n2", addrs[1])...)
	_ = n1

	c := api.NewClient(&http.Client{Timeout: 2 * time.Second}, urls)
	ctx := context.Background()
	for id, u := range urls {
		eventually(t, 10*time.Second, id+" up", func() error {
			_, err := c.Status(ctx, u)
			return err
		})
	}
	// Each node sees the other alive through gossip over HTTP.
	eventually(t, 5*time.Second, "gossip", func() error {
		for _, u := range urls {
			st, err := c.Status(ctx, u)
			if err != nil {
				return err
			}
			if st.Gossip == nil || st.Gossip.Acks == 0 {
				return fmt.Errorf("%s: no acked pings yet", st.Node)
			}
			for _, m := range st.Membership {
				if m.State != gossip.Alive {
					return fmt.Errorf("%s sees %s %v", st.Node, m.ID, m.State)
				}
			}
			if len(st.Members) != 2 {
				return fmt.Errorf("%s members %v", st.Node, st.Members)
			}
		}
		return nil
	})

	res, err := c.WriteEvent(ctx, urls["n1"], a)
	if err != nil {
		t.Fatalf("write through n1: %v\n%s", err, n1.out.String())
	}
	if res.Acks != 2 || len(res.Replicas) != 2 {
		t.Fatalf("write result %+v", res)
	}
	// n2's own store, not a quorum read, holds the record.
	rec, found, err := c.GetReplica(ctx, "n2", a.ID)
	if err != nil || !found || rec.Event.Updated != a.Updated {
		t.Fatalf("n2 replica: found=%v err=%v rec=%+v", found, err, rec)
	}
	got, err := c.ReadEvent(ctx, urls["n2"], a.Tile, a.ID)
	if err != nil || !got.Found || got.Replies != 2 {
		t.Fatalf("quorum read through n2: %+v, %v", got, err)
	}

	// n2 goes away; a write through n1 cannot reach W=2 but is hinted.
	n2.stop(t)
	if _, err := c.WriteEvent(ctx, urls["n1"], b); err == nil {
		t.Fatal("write with n2 down reached W=2")
	}
	st, err := c.Status(ctx, urls["n1"])
	if err != nil || st.Hints == nil || st.Hints.Pending != 1 {
		t.Fatalf("n1 hints after the failed write: %+v, %v", st.Hints, err)
	}

	// n2 restarts empty and gets b from the hint and a from anti-entropy.
	n2 = startProc(t, flags("n2", addrs[1])...)
	eventually(t, 10*time.Second, "restarted n2 catches up", func() error {
		for _, ev := range []ingest.Event{a, b} {
			_, found, err := c.GetReplica(ctx, "n2", ev.ID)
			if err != nil {
				return err
			}
			if !found {
				return fmt.Errorf("n2 lacks %s", ev.ID)
			}
		}
		return nil
	})
	st, err = c.Status(ctx, urls["n1"])
	if err != nil || st.Hints.Pending != 0 || st.Hints.Delivered != 1 {
		t.Fatalf("n1 hints after n2 restarted: %+v, %v", st.Hints, err)
	}
	n2.stop(t)
	n1.stop(t)
}

func TestServeFlags(t *testing.T) {
	if _, err := parsePeers("n1=http://a:1,n2"); err == nil {
		t.Fatal("peer without url accepted")
	}
	if _, err := parsePeers("n1=a:1"); err == nil {
		t.Fatal("peer without scheme accepted")
	}
	if _, err := parsePeers("n1=http://a:1,n1=http://b:1"); err == nil {
		t.Fatal("duplicate peer accepted")
	}
	pm, err := parsePeers(" n1=http://a:7001/ , n2=http://b:7001,")
	if err != nil || len(pm) != 2 || pm["n1"] != "http://a:7001" || pm["n2"] != "http://b:7001" {
		t.Fatalf("parsePeers = %v, %v", pm, err)
	}
	var out bytes.Buffer
	if err := dispatch([]string{"serve", "-addr", "127.0.0.1:0"}, &out); err == nil {
		t.Fatal("serve without -id started")
	}
	// W=2 with one configured node can never be met.
	if err := dispatch([]string{"serve", "-id", "n1", "-addr", "127.0.0.1:0"}, &out); err == nil {
		t.Fatal("serve with W > nodes started")
	}
	if _, err := startServe(serveConfig{ID: "n1", Addr: "127.0.0.1:0", Quorum: replicate.Config{N: 3, W: 4, R: 1}}, nil); err == nil {
		t.Fatal("W > N accepted")
	}
}
