package main

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"

	"github.com/AadarshM17/quake-mesh/internal/replay"
)

// fullMonthPath is the whole January 2024 query, fetched with
//
//	go run ./cmd/fetchusgs -limit 0 -out data/usgs_2024-01_m2.5.geojson
//
// It is not committed; the tests below skip without it. CI fetches it in
// its own job.
const fullMonthPath = "../../data/usgs_2024-01_m2.5.geojson"

// fullMonth returns the number of events USGS returned for the query, or
// skips the test when the month has not been fetched.
func fullMonth(t *testing.T) int {
	t.Helper()
	b, err := os.ReadFile(fullMonthPath)
	if os.IsNotExist(err) {
		t.Skipf("%s not fetched", fullMonthPath)
	}
	if err != nil {
		t.Fatal(err)
	}
	var fc struct {
		Metadata struct {
			ResponseCount int `json:"responseCount"`
		} `json:"metadata"`
		Features []json.RawMessage `json:"features"`
	}
	if err := json.Unmarshal(b, &fc); err != nil {
		t.Fatal(err)
	}
	if fc.Metadata.ResponseCount != len(fc.Features) {
		t.Fatalf("%s holds %d of %d events; fetch it with -limit 0", fullMonthPath, len(fc.Features), fc.Metadata.ResponseCount)
	}
	return len(fc.Features)
}

// The month replays like the extract: every event on its 3 owners, every
// quorum read right, and no quake stored twice. With the derived versions a
// store without id merging would hold one duplicate per derived version
// beyond the one that reuses its event's own id; the merged cluster ends in
// the plain replay's state.
func TestFullMonthRun(t *testing.T) {
	events := fullMonth(t)
	var out bytes.Buffer
	plain, err := runCmd([]string{"-data", fullMonthPath}, &out)
	if err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	if plain.Events != events || plain.Skipped != 0 || plain.Verified != events || plain.Copies != 3*events {
		t.Fatalf("plain report %+v", plain)
	}
	none := replay.Dups{Records: 3 * events, Quakes: 3 * events}
	if plain.DupsBefore != (replay.Dups{Records: events, Quakes: events}) || plain.DupsAfter != none {
		t.Fatalf("plain dups before %+v after %+v", plain.DupsBefore, plain.DupsAfter)
	}
	evs, _, err := replay.Load(fullMonthPath)
	if err != nil {
		t.Fatal(err)
	}
	multi := 0
	for _, ev := range evs {
		if len(ev.IDs) > 1 {
			multi++
		}
	}
	out.Reset()
	derived, err := runCmd([]string{"-data", fullMonthPath, "-derived"}, &out)
	if err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	want := replay.Dups{Records: events + derived.Derived - multi, Quakes: events, Duplicates: derived.Derived - multi}
	if derived.DupsBefore != want || derived.DupsAfter != none {
		t.Fatalf("derived dups before %+v (want %+v) after %+v", derived.DupsBefore, want, derived.DupsAfter)
	}
	if derived.State != plain.State {
		t.Fatalf("derived replay ends in %s, plain in %s", derived.State, plain.State)
	}
}

// The seed 7 scenario on the month: no acknowledged write lost, every pair's
// roots equal, and no stale answer at R=2.
func TestFullMonthChaosSeed7(t *testing.T) {
	fullMonth(t)
	var out bytes.Buffer
	sum, err := chaosCmd([]string{"-data", fullMonthPath, "--seed", "7", "--partition", "2/3"}, &out)
	if err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	if sum.Lost != 0 || sum.UnderReplicated != 0 || sum.NotConverged != 0 || sum.Acked == 0 {
		t.Fatalf("summary %+v\n%s", sum, out.String())
	}
	if len(sum.Reads) != 2 || sum.Reads[1].R != 2 || sum.Reads[1].All.Stale != 0 {
		t.Fatalf("reads %+v", sum.Reads)
	}
}
