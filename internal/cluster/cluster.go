// Package cluster starts several quake-mesh nodes inside one process, each
// with its own store and its own HTTP server on a loopback port. Nodes talk
// to each other over real HTTP, so the same code paths run as in a
// multi-process deployment.
package cluster

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/AadarshM17/quake-mesh/internal/antientropy"
	"github.com/AadarshM17/quake-mesh/internal/api"
	"github.com/AadarshM17/quake-mesh/internal/gossip"
	"github.com/AadarshM17/quake-mesh/internal/replicate"
	"github.com/AadarshM17/quake-mesh/internal/ring"
	"github.com/AadarshM17/quake-mesh/internal/store"
)

// Options configure a local cluster.
type Options struct {
	Nodes  int // number of nodes, named n1..nN
	VNodes int // virtual nodes per member on the ring
	Config replicate.Config
	// WrapTransport, if set, wraps the peer client each node's coordinator
	// uses, for example with a chaos.Net. It gets the node id.
	WrapTransport func(self string, t replicate.Transport) replicate.Transport
	// MaxHints bounds each node's hinted-handoff queue (0 means
	// replicate.DefaultMaxHints).
	MaxHints int
	// HandoffInterval is how often each node retries its hints (0 means
	// DefaultHandoffInterval; negative turns the background loop off, and
	// callers run Coordinator.DeliverHints themselves).
	HandoffInterval time.Duration
	// NoReadRepair turns read repair off (it is on by default).
	NoReadRepair bool
	// Gossip configures every node's membership protocol. Rounds only run
	// after StartGossip or when the caller calls Node.Gossip.Tick.
	Gossip gossip.Config
	// WrapGossip, if set, wraps the client each node's gossip uses, for
	// example with chaos.Net.Gossip. It gets the node id.
	WrapGossip func(self string, t gossip.Transport) gossip.Transport
}

// DefaultHandoffInterval is how often nodes retry pending hints.
const DefaultHandoffInterval = 100 * time.Millisecond

// Node is one running member.
type Node struct {
	ID    string
	URL   string
	Store *store.Store
	Coord *replicate.Coordinator
	// AE serves this node's Merkle trees and runs its syncs with
	// co-replicas over the cluster's HTTP client.
	AE *antientropy.Node
	// Gossip is this node's membership view and failure detector.
	Gossip *gossip.Node
	srv    *http.Server
}

// Local is a running in-process cluster.
type Local struct {
	Nodes  []*Node
	Ring   *ring.Ring
	Client *api.Client
	bg     context.Context
	stop   context.CancelFunc
}

// Start launches the cluster. Call Close when done.
func Start(opts Options) (*Local, error) {
	if opts.Nodes < 1 {
		return nil, errors.New("cluster needs at least one node")
	}
	if opts.VNodes == 0 {
		opts.VNodes = 128
	}
	if err := opts.Config.Validate(); err != nil {
		return nil, err
	}
	ids := make([]string, opts.Nodes)
	for i := range ids {
		ids[i] = fmt.Sprintf("n%d", i+1)
	}
	hc := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        256,
			MaxIdleConnsPerHost: 64,
			IdleConnTimeout:     30 * time.Second,
		},
	}
	if opts.HandoffInterval == 0 {
		opts.HandoffInterval = DefaultHandoffInterval
	}
	bg, stop := context.WithCancel(context.Background())
	l := &Local{Ring: ring.New(opts.VNodes, ids...), Client: api.NewClient(hc, nil), bg: bg, stop: stop}
	for _, id := range ids {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			l.Close()
			return nil, err
		}
		n := &Node{ID: id, URL: "http://" + ln.Addr().String(), Store: store.New()}
		var tr replicate.Transport = l.Client
		if opts.WrapTransport != nil {
			tr = opts.WrapTransport(id, tr)
		}
		n.Coord = &replicate.Coordinator{Self: id, Ring: l.Ring, Local: n.Store, Transport: tr, Config: opts.Config,
			Hints: replicate.NewHints(opts.MaxHints)}
		if !opts.NoReadRepair {
			n.Coord.Repair = replicate.NewReadRepair()
		}
		n.AE = &antientropy.Node{Self: id, Ring: l.Ring, N: opts.Config.N, Local: n.Store}
		var gt gossip.Transport = l.Client
		if opts.WrapGossip != nil {
			gt = opts.WrapGossip(id, gt)
		}
		n.Gossip = gossip.New(id, ids, gt, opts.Gossip)
		n.srv = &http.Server{Handler: (&api.Server{Coord: n.Coord, AE: n.AE, Gossip: n.Gossip}).Handler(), ReadHeaderTimeout: 5 * time.Second}
		l.Client.SetPeer(id, n.URL)
		l.Nodes = append(l.Nodes, n)
		go func() { _ = n.srv.Serve(ln) }()
		if opts.HandoffInterval > 0 {
			go n.Coord.RunHandoff(bg, opts.HandoffInterval)
		}
	}
	return l, nil
}

// StartAntiEntropy makes every node sync its Merkle trees with each
// co-replica every interval until Close. Anti-entropy traffic uses the
// cluster's HTTP client directly, not Options.WrapTransport.
func (l *Local) StartAntiEntropy(every time.Duration) {
	for _, n := range l.Nodes {
		go n.AE.Run(l.bg, l.Client, every)
	}
}

// StartGossip makes every node run a gossip round every interval until
// Close.
func (l *Local) StartGossip(every time.Duration) {
	for _, n := range l.Nodes {
		go n.Gossip.Run(l.bg, every)
	}
}

// Node returns the member with the given id, or nil.
func (l *Local) Node(id string) *Node {
	for _, n := range l.Nodes {
		if n.ID == id {
			return n
		}
	}
	return nil
}

// Close stops every server.
func (l *Local) Close() {
	if l.stop != nil {
		l.stop()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for _, n := range l.Nodes {
		_ = n.srv.Shutdown(ctx)
	}
}
