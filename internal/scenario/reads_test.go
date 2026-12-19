package scenario

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/replicate"
	"github.com/AadarshM17/quake-mesh/internal/store"
)

// A hand-built case: six GETs for an acknowledged write at updated=10.
func TestReadTallyCounting(t *testing.T) {
	want := ingest.Event{ID: "a", Updated: 10}
	at := func(updated int64) replicate.ReadResult {
		return replicate.ReadResult{Found: true, Record: store.Record{Event: ingest.Event{ID: "a", Updated: updated}}}
	}
	var tl ReadTally
	tl.Add(want, at(10), nil)                              // fresh
	tl.Add(want, at(11), nil)                              // newer than the ack: fresh
	tl.Add(want, at(9), nil)                               // older revision: stale
	tl.Add(want, replicate.ReadResult{}, nil)              // not found: stale
	tl.Add(want, at(10), errors.New("503"))                // quorum not reached: not answered
	tl.Add(want, replicate.ReadResult{}, context.Canceled) // not answered
	if (tl != ReadTally{GETs: 6, Answered: 4, Stale: 2}) {
		t.Fatalf("tally %+v", tl)
	}
	if tl.AnsweredShare() != 4.0/6 || tl.StaleShare() != 0.5 {
		t.Fatalf("shares %v %v", tl.AnsweredShare(), tl.StaleShare())
	}
	var sum ReadTally
	sum.Merge(tl)
	sum.Merge(ReadTally{GETs: 4, Answered: 0})
	if (sum != ReadTally{GETs: 10, Answered: 4, Stale: 2}) || (ReadTally{}).StaleShare() != 0 || (ReadTally{}).AnsweredShare() != 0 {
		t.Fatalf("merged %+v", sum)
	}
}

// Seed 7 with the read probe: the numbers are the ones the probe measured.
// At R=1 both sides answer what they can reach and some answers are stale;
// at R=2 (W+R > N) no answer is stale, the 2-node side (one node crashed)
// answers nothing, and the 3-node side answers only tiles with two owners
// on its side. The probe changes nothing the scenario measures afterwards.
func TestSeed7ReadProbe(t *testing.T) {
	evs := load(t)
	var tl bytes.Buffer
	cfg := Config{Seed: 7, Split: []int{2, 3}, Crash: true, Events: evs, ReadQuorums: []int{1, 2}, Timeline: &tl}
	a, err := Run(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	checkSafe(t, a)
	want := []ReadProbe{
		{R: 1, Sides: []ReadTally{{GETs: 564, Answered: 381, Stale: 124}, {GETs: 564, Answered: 564, Stale: 70}},
			All: ReadTally{GETs: 1128, Answered: 945, Stale: 194}},
		{R: 2, Sides: []ReadTally{{GETs: 564, Answered: 0, Stale: 0}, {GETs: 564, Answered: 425, Stale: 0}},
			All: ReadTally{GETs: 1128, Answered: 425, Stale: 0}},
	}
	if !reflect.DeepEqual(a.Reads, want) {
		t.Fatalf("reads %+v", a.Reads)
	}
	if !strings.Contains(tl.String(), "reads at R=2 from {n1,n2,n3}: 425 of 564 GETs answered, 0 of them stale") {
		t.Fatalf("timeline:\n%s", tl.String())
	}

	cfg.ReadQuorums, cfg.Timeline = nil, nil
	b, err := Run(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	a.Reads, a.Converge, b.Converge = nil, 0, 0
	if !reflect.DeepEqual(a, b) {
		t.Fatalf("the probe changed the scenario:\n%+v\n%+v", a, b)
	}
}

func TestReadQuorumOutOfRange(t *testing.T) {
	_, err := Run(context.Background(), Config{Seed: 1, Events: load(t)[:10], ReadQuorums: []int{4}})
	if err == nil || !strings.Contains(err.Error(), "read quorum 4") {
		t.Fatalf("err = %v", err)
	}
}
