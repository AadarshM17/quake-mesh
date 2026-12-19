package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/AadarshM17/quake-mesh/internal/replay"
)

const fixturePath = "../../testdata/usgs_2024-01_m2.5_first1000.geojson"

// End to end: replay the real 1,000-event extract into five nodes over HTTP
// and check the final state.
func TestRunReplaysFixture(t *testing.T) {
	var out bytes.Buffer
	rep, err := runCmd([]string{"-data", fixturePath}, &out)
	if err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	if rep.Events != 1000 || rep.Failed != 0 || rep.Verified != 1000 {
		t.Fatalf("report %+v", rep)
	}
	// The extract has no two features sharing a network id, so every event
	// is stored once on each of its N=3 replicas.
	if rep.Copies != 3000 {
		t.Fatalf("copies = %d, want 3000", rep.Copies)
	}
	ingested, stored, tiles := 0, 0, 0
	for _, id := range []string{"n1", "n2", "n3", "n4", "n5"} {
		ingested += rep.PerNode[id]
		stored += rep.StoredByNode[id]
		tiles += rep.PrimaryTiles[id]
	}
	if ingested != 1000 || stored != 3000 || tiles != 64800 {
		t.Fatalf("ingested=%d stored=%d tiles=%d", ingested, stored, tiles)
	}
	if rep.DupsBefore.Duplicates != 0 || rep.DupsAfter != (replay.Dups{Records: 3000, Quakes: 3000}) {
		t.Fatalf("dups before %+v after %+v", rep.DupsBefore, rep.DupsAfter)
	}
	if !strings.Contains(out.String(), "verify:  1000/1000") {
		t.Fatalf("output:\n%s", out.String())
	}
}

func TestDispatchErrors(t *testing.T) {
	var out bytes.Buffer
	if err := dispatch(nil, &out); err == nil {
		t.Fatal("expected error with no subcommand")
	}
	if err := dispatch([]string{"bogus"}, &out); err == nil {
		t.Fatal("expected error for unknown subcommand")
	}
	if _, err := runCmd([]string{"-data", fixturePath, "-n", "3", "-w", "4"}, &out); err == nil {
		t.Fatal("expected error for W > N")
	}
}

func TestDispatchVersion(t *testing.T) {
	defer func(v string) { version = v }(version)
	version = "v1.2.3"
	var out bytes.Buffer
	if err := dispatch([]string{"version"}, &out); err != nil {
		t.Fatal(err)
	}
	if got := out.String(); got != "quakectl v1.2.3\n" {
		t.Errorf("version printed %q", got)
	}
}

// The derived replay also feeds 620 older single-network versions (derived
// from the ids lists, not USGS data). Every one is older than its real event
// and lists a subset of its ids, so the cluster must end in exactly the
// state of the plain replay.
func TestRunDerivedEndsInPlainState(t *testing.T) {
	var out bytes.Buffer
	plain, err := runCmd([]string{"-data", fixturePath}, &out)
	if err != nil {
		t.Fatalf("plain: %v\n%s", err, out.String())
	}
	out.Reset()
	derived, err := runCmd([]string{"-data", fixturePath, "-derived"}, &out)
	if err != nil {
		t.Fatalf("derived: %v\n%s", err, out.String())
	}
	if derived.Derived != 620 || derived.Failed != 0 || derived.Verified != 1000 {
		t.Fatalf("derived report %+v", derived)
	}
	if derived.State != plain.State || derived.Aliases != plain.Aliases || derived.Copies != plain.Copies {
		t.Fatalf("final states differ: plain %s (%d aliases), derived %s (%d aliases)",
			plain.State, plain.Aliases, derived.State, derived.Aliases)
	}
	// Keyed by id alone, the 620 derived versions would add 321 records (299
	// of them reuse the real event's id); id merging leaves none.
	if derived.DupsBefore != (replay.Dups{Records: 1321, Quakes: 1000, Duplicates: 321}) ||
		derived.DupsAfter != (replay.Dups{Records: 3000, Quakes: 3000}) {
		t.Fatalf("dups before %+v after %+v", derived.DupsBefore, derived.DupsAfter)
	}
	if !strings.Contains(out.String(), "dups:    without id merging 1321 records for 1000 quakes, 321 duplicates (24.3%); stored: 0 duplicates in 3000 records on 5 nodes (0.0%)") {
		t.Fatalf("dups line:\n%s", out.String())
	}
	if !strings.Contains(out.String(), "DERIVED, not USGS data") {
		t.Fatalf("derived output is not labelled:\n%s", out.String())
	}
}
