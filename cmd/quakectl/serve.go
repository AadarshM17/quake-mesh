package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/AadarshM17/quake-mesh/internal/antientropy"
	"github.com/AadarshM17/quake-mesh/internal/api"
	"github.com/AadarshM17/quake-mesh/internal/gossip"
	"github.com/AadarshM17/quake-mesh/internal/replicate"
	"github.com/AadarshM17/quake-mesh/internal/ring"
	"github.com/AadarshM17/quake-mesh/internal/store"
)

// serveConfig is one node of a multi-process cluster.
type serveConfig struct {
	ID          string
	Addr        string            // listen address, e.g. :7001
	Peers       map[string]string // node id -> base URL; may include ID itself
	VNodes      int
	Quorum      replicate.Config
	GossipEvery time.Duration // 0: no gossip rounds (pings are still answered)
	AEEvery     time.Duration // 0: no anti-entropy rounds
	HintEvery   time.Duration // 0: no hint redelivery
}

// parsePeers reads "n1=http://host:7001,n2=http://host:7002".
func parsePeers(s string) (map[string]string, error) {
	peers := map[string]string{}
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		id, raw, ok := strings.Cut(part, "=")
		if !ok || id == "" {
			return nil, fmt.Errorf("peer %q: want id=url", part)
		}
		u, err := url.Parse(raw)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return nil, fmt.Errorf("peer %q: want an http:// or https:// base URL", part)
		}
		if _, dup := peers[id]; dup {
			return nil, fmt.Errorf("peer %q listed twice", id)
		}
		peers[id] = strings.TrimRight(raw, "/")
	}
	return peers, nil
}

// served is a running node: its HTTP server and background loops.
type served struct {
	ID      string
	Addr    string // address the listener got
	Members []string
	srv     *http.Server
	stop    context.CancelFunc
	done    chan error
}

// startServe builds one node from cfg, listens on cfg.Addr and starts its
// gossip, anti-entropy and hint loops. The ring holds every configured
// node (cfg.ID and the peers) and stays fixed.
func startServe(cfg serveConfig, log *slog.Logger) (*served, error) {
	if cfg.ID == "" {
		return nil, errors.New("-id is required")
	}
	if err := cfg.Quorum.Validate(); err != nil {
		return nil, err
	}
	if cfg.VNodes <= 0 {
		cfg.VNodes = 128
	}
	members := []string{cfg.ID}
	others := []string{}
	for id := range cfg.Peers {
		if id != cfg.ID {
			members = append(members, id)
			others = append(others, id)
		}
	}
	sort.Strings(members)
	sort.Strings(others)
	if cfg.Quorum.W > len(members) || cfg.Quorum.R > len(members) {
		return nil, fmt.Errorf("W=%d and R=%d need at least that many nodes, have %d", cfg.Quorum.W, cfg.Quorum.R, len(members))
	}

	hc := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        256,
			MaxIdleConnsPerHost: 64,
			IdleConnTimeout:     30 * time.Second,
		},
	}
	client := api.NewClient(hc, cfg.Peers)
	rg := ring.New(cfg.VNodes, members...)
	st := store.New()
	coord := &replicate.Coordinator{Self: cfg.ID, Ring: rg, Local: st, Transport: client, Config: cfg.Quorum,
		Hints: replicate.NewHints(0), Repair: replicate.NewReadRepair()}
	ae := &antientropy.Node{Self: cfg.ID, Ring: rg, N: cfg.Quorum.N, Local: st}
	gs := gossip.New(cfg.ID, members, client, gossip.Config{})

	ln, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		return nil, err
	}
	bg, stop := context.WithCancel(context.Background())
	s := &served{ID: cfg.ID, Addr: ln.Addr().String(), Members: members, stop: stop, done: make(chan error, 1),
		srv: &http.Server{Handler: (&api.Server{Coord: coord, AE: ae, Gossip: gs, Log: log}).Handler(),
			ReadHeaderTimeout: 5 * time.Second}}
	go func() {
		err := s.srv.Serve(ln)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		s.done <- err
	}()
	if cfg.GossipEvery > 0 {
		go gs.Run(bg, cfg.GossipEvery)
	}
	if cfg.AEEvery > 0 {
		go ae.Run(bg, client, cfg.AEEvery)
	}
	if cfg.HintEvery > 0 {
		go coord.RunHandoff(bg, cfg.HintEvery)
	}
	log.Info("serving", "node", cfg.ID, "addr", s.Addr, "members", strings.Join(members, ","), "peers", strings.Join(others, ","),
		"n", cfg.Quorum.N, "w", cfg.Quorum.W, "r", cfg.Quorum.R)
	return s, nil
}

// Close stops the background loops and shuts the server down, letting
// requests in flight finish for up to timeout.
func (s *served) Close(timeout time.Duration) error {
	s.stop()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if err := s.srv.Shutdown(ctx); err != nil {
		return err
	}
	return <-s.done
}

// serveCmd runs one node until SIGINT or SIGTERM.
func serveCmd(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	fs.SetOutput(out)
	id := fs.String("id", "", "this node's id, e.g. n1 (required)")
	addr := fs.String("addr", ":7001", "listen address")
	peers := fs.String("peers", "", "comma-separated id=base-URL list of the cluster's nodes, e.g. n1=http://n1:7001,n2=http://n2:7001 (this node's own entry is optional)")
	vnodes := fs.Int("vnodes", 128, "virtual nodes per member")
	n := fs.Int("n", 3, "replicas per tile (N)")
	w := fs.Int("w", 2, "write quorum (W)")
	r := fs.Int("r", 2, "read quorum (R)")
	timeout := fs.Duration("timeout", 2*time.Second, "per-replica request timeout")
	gossipEvery := fs.Duration("gossip-every", 500*time.Millisecond, "gossip round interval (0: off)")
	aeEvery := fs.Duration("ae-every", 5*time.Second, "anti-entropy round interval (0: off)")
	hintEvery := fs.Duration("hint-every", 100*time.Millisecond, "hinted-handoff retry interval (0: off)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	pm, err := parsePeers(*peers)
	if err != nil {
		return err
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	s, err := startServe(serveConfig{ID: *id, Addr: *addr, Peers: pm, VNodes: *vnodes,
		Quorum:      replicate.Config{N: *n, W: *w, R: *r, Timeout: *timeout},
		GossipEvery: *gossipEvery, AEEvery: *aeEvery, HintEvery: *hintEvery}, log)
	if err != nil {
		return err
	}
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(sig)
	select {
	case got := <-sig:
		log.Info("shutting down", "node", s.ID, "signal", got.String())
		return s.Close(5 * time.Second)
	case err := <-s.done:
		s.stop()
		return err
	}
}
