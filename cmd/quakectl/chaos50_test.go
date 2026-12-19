//go:build !race

package main

import (
	"bytes"
	"testing"
)

// The acceptance run: 50 seeds of a 2/3 split with a single-node crash at
// N=3 W=2 R=2 converge with no lost acknowledged writes. It takes about a
// minute, so it is skipped with -short and under the race detector; CI runs
// it in a separate step without -race.
func TestChaosFiftySeedsLoseNothing(t *testing.T) {
	if testing.Short() {
		t.Skip("50 cluster runs")
	}
	var out bytes.Buffer
	sum, err := chaosCmd([]string{"-data", fixturePath, "-seed", "1", "-runs", "50"}, &out)
	if err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	if len(sum.Runs) != 50 || sum.Lost != 0 || sum.UnderReplicated != 0 || sum.NotConverged != 0 {
		t.Fatalf("summary %+v", sum)
	}
	// Measured on seeds 1-50: 5 to 7 rounds to equal roots.
	if sum.RoundsP50 < 5 || sum.RoundsP99 > 7 {
		t.Fatalf("rounds p50 %d p99 %d", sum.RoundsP50, sum.RoundsP99)
	}
	// W+R > N: no answer at R=2 is stale, while R=1 answers more GETs and
	// some of them are stale.
	if len(sum.Reads) != 2 || sum.Reads[1].R != 2 || sum.Reads[1].All.Stale != 0 ||
		sum.Reads[0].All.Stale == 0 || sum.Reads[0].All.Answered <= sum.Reads[1].All.Answered {
		t.Fatalf("reads %+v", sum.Reads)
	}
	t.Logf("convergence p50 %s p99 %s, rounds p50 %d p99 %d, %d acknowledged writes, 0 lost",
		sum.ConvergeP50, sum.ConvergeP99, sum.RoundsP50, sum.RoundsP99, sum.Acked)
}
