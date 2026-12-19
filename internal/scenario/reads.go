package scenario

import (
	"context"

	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/replicate"
)

// ReadTally counts the GET requests of a read probe.
//
// A GET is answered when the coordinator got R replies (a quorum read that
// failed is not answered). An answered GET is stale when it returned an
// older revision of the event than the newest acknowledged write, or no
// record at all although a write of the event was acknowledged.
type ReadTally struct {
	GETs     int
	Answered int
	Stale    int
}

// Add counts one GET for the acknowledged write want, which returned res
// and err.
func (t *ReadTally) Add(want ingest.Event, res replicate.ReadResult, err error) {
	t.GETs++
	if err != nil {
		return
	}
	t.Answered++
	if !res.Found || res.Record.Event.Updated < want.Updated {
		t.Stale++
	}
}

// Merge adds o's counts to t.
func (t *ReadTally) Merge(o ReadTally) {
	t.GETs += o.GETs
	t.Answered += o.Answered
	t.Stale += o.Stale
}

// AnsweredShare is Answered/GETs, or 0 with no GETs.
func (t ReadTally) AnsweredShare() float64 { return share(t.Answered, t.GETs) }

// StaleShare is Stale/Answered: the share of answers that were stale, or 0
// with no answers.
func (t ReadTally) StaleShare() float64 { return share(t.Stale, t.Answered) }

func share(a, b int) float64 {
	if b == 0 {
		return 0
	}
	return float64(a) / float64(b)
}

// ReadProbe is the read probe at one read quorum during the split: one
// tally per partition group (in the order of Config.Split; a single group
// holding every node when there is no split) and their sum.
type ReadProbe struct {
	R     int
	Sides []ReadTally
	All   ReadTally
}

// probeReads reads every acknowledged write once from each side at each
// quorum in Config.ReadQuorums, through the side's live nodes in turn. It
// runs at the end of the split, before the heal. Read repair is off in a
// scenario and nothing is written, so the probe does not change any store.
func (s *sim) probeReads(ctx context.Context, groups [][]string) {
	if len(groups) == 0 {
		groups = [][]string{s.ids}
	}
	s.cl.Gate.Wait()
	for _, r := range s.cfg.ReadQuorums {
		p := ReadProbe{R: r, Sides: make([]ReadTally, len(groups))}
		for g, nodes := range groups {
			live := s.live(nodes)
			if len(live) == 0 {
				continue // the side's only node crashed: nobody to ask
			}
			for i, ev := range s.acked {
				n := s.cl.Node(live[i%len(live)])
				res, err := s.cl.Client.ReadEventQuorum(ctx, n.URL, ev.Tile, ev.ID, r)
				p.Sides[g].Add(ev, res, err)
			}
			p.All.Merge(p.Sides[g])
		}
		s.res.Reads = append(s.res.Reads, p)
		for g, t := range p.Sides {
			s.logf("reads at R=%d from %s: %d of %d GETs answered, %d of them stale",
				r, fmtGroups(groups[g:g+1]), t.Answered, t.GETs, t.Stale)
		}
	}
}
