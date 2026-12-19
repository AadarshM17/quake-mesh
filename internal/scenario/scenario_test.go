package scenario

import (
	"bytes"
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/replay"
)

const fixture = "../../testdata/usgs_2024-01_m2.5_first1000.geojson"

// Bounds asserted for every fixed seed below. They are the maxima measured
// over seeds 1-50 of the 2/3 split with a crash (rounds to equal roots 5-7,
// rounds until gossip shows everyone alive 6-7), so a change that slows
// convergence fails the test.
const (
	maxRoundsToConverge = 7
	maxRoundsToRejoin   = 7
)

func load(t *testing.T) []ingest.Event {
	t.Helper()
	evs, _, err := replay.Load(fixture)
	if err != nil {
		t.Fatal(err)
	}
	return evs
}

func checkSafe(t *testing.T, r Result) {
	t.Helper()
	if !r.Converged || r.Lost != 0 || r.UnderReplicated != 0 {
		t.Fatalf("seed %d: converged=%v lost=%d under-replicated=%d", r.Seed, r.Converged, r.Lost, r.UnderReplicated)
	}
	if r.Acked+r.Failed != r.Writes || r.Writes != 1000 {
		t.Fatalf("seed %d: %d acked + %d failed of %d writes", r.Seed, r.Acked, r.Failed, r.Writes)
	}
}

// Seed 7, the demo scenario: a 2/3 split with a crash. The numbers are the
// ones the scenario produced; every protocol step is driven in a fixed order,
// so they repeat exactly, and a second run must match the first.
func TestSeed7PartitionAndCrash(t *testing.T) {
	evs := load(t)
	var tl bytes.Buffer
	cfg := Config{Seed: 7, Split: []int{2, 3}, Crash: true, Events: evs, Timeline: &tl}
	a, err := Run(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	checkSafe(t, a)
	want := []Side{{Nodes: []string{"n4", "n5"}, Acked: 70, Failed: 305}, {Nodes: []string{"n1", "n2", "n3"}, Acked: 244, Failed: 131}}
	if !reflect.DeepEqual(a.Groups, want) || a.Crashed != "n4" {
		t.Fatalf("groups %+v crashed %s", a.Groups, a.Crashed)
	}
	if a.Acked != 564 || a.DivergentEvents != 709 || a.DivergentPairs != 7 || a.Rounds != 7 || a.MembershipRounds != 6 {
		t.Fatalf("result %+v", a)
	}
	for _, line := range []string{"split {n4,n5} | {n1,n2,n3}", "crash n4", "divergent writes on {n4,n5}",
		"heal, restart n4 with an empty store: 709 of 1000", "roots match on all 10 pairs after 7 rounds", "0 lost"} {
		if !strings.Contains(tl.String(), line) {
			t.Fatalf("timeline lacks %q:\n%s", line, tl.String())
		}
	}
	t.Logf("timeline:\n%s", tl.String())

	cfg.Timeline = nil
	b, err := Run(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	a.Converge, b.Converge = 0, 0
	if !reflect.DeepEqual(a, b) {
		t.Fatalf("same seed, different results:\n%+v\n%+v", a, b)
	}
}

// Fixed seeds of the 2/3 split with a crash: no acknowledged write is lost,
// every owner holds every acknowledged write, and convergence stays within
// the measured bounds.
func TestFixedSeedsLoseNoAcknowledgedWrites(t *testing.T) {
	evs := load(t)
	for seed := int64(1); seed <= 5; seed++ {
		r, err := Run(context.Background(), Config{Seed: seed, Split: []int{2, 3}, Crash: true, Events: evs})
		if err != nil {
			t.Fatal(err)
		}
		checkSafe(t, r)
		if r.DivergentEvents == 0 || r.Rounds < 1 || r.Rounds > maxRoundsToConverge ||
			r.MembershipRounds < 1 || r.MembershipRounds > maxRoundsToRejoin {
			t.Fatalf("seed %d: %+v", seed, r)
		}
		t.Logf("seed %d: crash %s, %d acked, %d divergent at heal, roots equal after %d rounds (%s), all alive after %d",
			seed, r.Crashed, r.Acked, r.DivergentEvents, r.Rounds, r.Converge, r.MembershipRounds)
	}
}

// Without a crash every write that missed a replica left a hint on its
// coordinator, so the first round's handoff repairs everything and
// anti-entropy finds nothing to move.
func TestPartitionOnlyHealsThroughHints(t *testing.T) {
	r, err := Run(context.Background(), Config{Seed: 7, Split: []int{2, 3}, Events: load(t)})
	if err != nil {
		t.Fatal(err)
	}
	checkSafe(t, r)
	if r.Crashed != "" || r.DivergentEvents == 0 || r.Rounds != 1 || r.HintsDelivered == 0 || r.Pulled+r.Pushed != 0 {
		t.Fatalf("%+v", r)
	}
	if r.FailedLanded != r.Failed {
		t.Fatalf("%d of %d failed writes landed; each was stored by at least its coordinator or a hint", r.FailedLanded, r.Failed)
	}
}

// A crash without a partition: every write still reaches W, and the empty
// restarted node is filled by anti-entropy.
func TestCrashOnly(t *testing.T) {
	r, err := Run(context.Background(), Config{Seed: 3, Crash: true, Events: load(t)})
	if err != nil {
		t.Fatal(err)
	}
	checkSafe(t, r)
	if r.Failed != 0 || len(r.Groups) != 0 || r.Crashed == "" || r.Pulled == 0 {
		t.Fatalf("%+v", r)
	}
}

func TestConfigErrors(t *testing.T) {
	evs := load(t)[:10]
	for _, c := range []Config{
		{},
		{Events: evs, Split: []int{2, 2}},
		{Events: evs, Split: []int{5}},
		{Events: evs, Split: []int{0, 5}},
		{Events: evs, Healthy: 11},
	} {
		if _, err := Run(context.Background(), c); err == nil {
			t.Fatalf("config %+v: no error", c)
		}
	}
}

func TestParseSplit(t *testing.T) {
	for in, want := range map[string][]int{"2/3": {2, 3}, "1/4": {1, 4}, "1/2/2": {1, 2, 2}, "": nil, "none": nil} {
		got, err := ParseSplit(in)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("%q: %v %v", in, got, err)
		}
	}
	for _, in := range []string{"2-3", "a/b", "0/5", "2/", "02/3"} {
		if _, err := ParseSplit(in); err == nil {
			t.Fatalf("%q: no error", in)
		}
	}
}
