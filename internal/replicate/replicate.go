// Package replicate coordinates quorum writes and reads across the replicas
// that the ring assigns to a tile. Any node can coordinate: it sends the
// request to the N owners of the tile and answers once W writes (or R reads)
// have succeeded. With W+R > N a read overlaps every acknowledged write in at
// least one replica, so it returns that write or a newer one.
package replicate

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/ring"
	"github.com/AadarshM17/quake-mesh/internal/store"
)

// Transport moves records to and from other nodes' local stores.
type Transport interface {
	PutReplica(ctx context.Context, node string, r store.Record) error
	GetReplica(ctx context.Context, node, id string) (r store.Record, found bool, err error)
}

// Config holds the replication factor and quorums.
type Config struct {
	N       int           // replicas per tile
	W       int           // acknowledgements needed for a write
	R       int           // replies needed for a read
	Timeout time.Duration // per-replica request timeout
}

// DefaultConfig is N=3, W=2, R=2.
var DefaultConfig = Config{N: 3, W: 2, R: 2, Timeout: 2 * time.Second}

// Validate checks that the quorums fit the replication factor.
func (c Config) Validate() error {
	if c.N < 1 || c.W < 1 || c.R < 1 || c.W > c.N || c.R > c.N {
		return fmt.Errorf("invalid quorum config N=%d W=%d R=%d", c.N, c.W, c.R)
	}
	return nil
}

// ErrQuorum means too few replicas answered.
var ErrQuorum = errors.New("quorum not reached")

// ErrBadQuorum means a request asked for a quorum outside 1..N.
var ErrBadQuorum = errors.New("bad quorum")

// Coordinator runs quorum operations on behalf of one node.
type Coordinator struct {
	Self      string
	Ring      *ring.Ring
	Local     *store.Store
	Transport Transport
	Config    Config
	// Hints, if set, keeps writes a replica missed so DeliverHints can
	// hand them over once it answers again (hinted handoff).
	Hints *Hints
	// Repair, if set, turns on read repair: after a quorum read the
	// newest record is pushed to replicas that replied with an older or
	// missing copy.
	Repair *ReadRepair
	// Gate, if set, makes ring changes wait for writes in flight.
	Gate *Gate
}

// WriteResult reports how a write went.
type WriteResult struct {
	Replicas []string `json:"replicas"`
	Acks     int      `json:"acks"`
}

// ReadResult reports how a read went.
type ReadResult struct {
	Record   store.Record `json:"record"`
	Found    bool         `json:"found"`
	Replicas []string     `json:"replicas"`
	Replies  int          `json:"replies"`
}

type reply struct {
	node  string
	rec   store.Record
	found bool
	err   error
}

func (c *Coordinator) owners(t ingest.Tile, need int) ([]string, error) {
	if err := c.Config.Validate(); err != nil {
		return nil, err
	}
	owners := c.Ring.Owners(string(t), c.Config.N)
	if len(owners) < need {
		return owners, fmt.Errorf("%w: %d replicas on ring, need %d", ErrQuorum, len(owners), need)
	}
	return owners, nil
}

func (c *Coordinator) put(ctx context.Context, node string, r store.Record) error {
	if node == c.Self {
		c.Local.Put(r)
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, c.Config.Timeout)
	defer cancel()
	return c.Transport.PutReplica(ctx, node, r)
}

func (c *Coordinator) get(ctx context.Context, node, id string) (store.Record, bool, error) {
	if node == c.Self {
		r, ok := c.Local.Get(id)
		return r, ok, nil
	}
	ctx, cancel := context.WithTimeout(ctx, c.Config.Timeout)
	defer cancel()
	return c.Transport.GetReplica(ctx, node, id)
}

// Write sends r to every owner of its tile and returns once W have stored
// it. Writes to the remaining owners carry on in the background and are not
// cancelled when ctx is. Each owner that fails gets a hint when c.Hints is
// set, whether or not the write reached its quorum. With c.Gate set, the
// write holds the gate until all of its puts have finished.
func (c *Coordinator) Write(ctx context.Context, r store.Record) (WriteResult, error) {
	release := c.Gate.enter()
	owners, err := c.owners(r.Event.Tile, c.Config.W)
	res := WriteResult{Replicas: owners}
	if err != nil {
		release()
		return res, err
	}
	bg := context.WithoutCancel(ctx)
	ch := make(chan reply, len(owners)) // buffered: late replies never block
	var puts sync.WaitGroup
	puts.Add(len(owners))
	go func() {
		puts.Wait()
		release()
	}()
	for _, n := range owners {
		go func(n string) {
			defer puts.Done()
			err := c.put(bg, n, r)
			if err != nil && c.Hints != nil {
				c.Hints.Add(n, r)
			}
			ch <- reply{node: n, err: err}
		}(n)
	}
	var errs []error
	for range owners {
		var rp reply
		select {
		case rp = <-ch:
		case <-ctx.Done():
			return res, ctx.Err()
		}
		if rp.err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", rp.node, rp.err))
			if len(errs) > len(owners)-c.Config.W {
				return res, fmt.Errorf("%w: write %s acked by %d of %d: %w",
					ErrQuorum, r.Event.ID, res.Acks, c.Config.W, errors.Join(errs...))
			}
			continue
		}
		res.Acks++
		if res.Acks >= c.Config.W {
			return res, nil
		}
	}
	return res, fmt.Errorf("%w: write %s", ErrQuorum, r.Event.ID)
}

// Read asks every owner of tile for id and returns the newest record among
// the first R replies. With c.Repair set, the remaining replies are still
// collected after the read returns and every stale or missing replica is
// repaired in the background.
func (c *Coordinator) Read(ctx context.Context, tile ingest.Tile, id string) (ReadResult, error) {
	return c.ReadQuorum(ctx, tile, id, 0)
}

// ReadQuorum is Read with a read quorum of r replies for this request only;
// r = 0 uses c.Config.R. r must be between 0 and N.
func (c *Coordinator) ReadQuorum(ctx context.Context, tile ingest.Tile, id string, r int) (ReadResult, error) {
	if r == 0 {
		r = c.Config.R
	}
	if r < 1 || r > c.Config.N {
		return ReadResult{}, fmt.Errorf("%w: read quorum %d, N=%d", ErrBadQuorum, r, c.Config.N)
	}
	owners, err := c.owners(tile, r)
	res := ReadResult{Replicas: owners}
	if err != nil {
		return res, err
	}
	getCtx, cancel := context.WithCancel(ctx)
	if c.Repair != nil {
		// Late replies feed the repair, so they outlive the read.
		getCtx, cancel = context.WithCancel(context.WithoutCancel(ctx))
	}
	repairing := false
	defer func() {
		if !repairing {
			cancel()
		}
	}()
	ch := make(chan reply, len(owners))
	for _, n := range owners {
		go func(n string) {
			r, ok, err := c.get(getCtx, n, id)
			ch <- reply{node: n, rec: r, found: ok, err: err}
		}(n)
	}
	var errs []error
	var seen []reply
	for i := range owners {
		var rp reply
		select {
		case rp = <-ch:
		case <-ctx.Done():
			return res, ctx.Err()
		}
		if rp.err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", rp.node, rp.err))
			if len(errs) > len(owners)-r {
				return res, fmt.Errorf("%w: read %s: %w", ErrQuorum, id, errors.Join(errs...))
			}
			continue
		}
		seen = append(seen, rp)
		res.Replies++
		if rp.found && (!res.Found || store.Newer(rp.rec, res.Record)) {
			res.Record, res.Found = rp.rec, true
		}
		if res.Replies >= r {
			if c.Repair != nil {
				repairing = true
				c.Repair.wg.Add(1)
				go func() {
					defer cancel()
					c.repair(seen, ch, len(owners)-i-1)
				}()
			}
			return res, nil
		}
	}
	return res, fmt.Errorf("%w: read %s", ErrQuorum, id)
}
