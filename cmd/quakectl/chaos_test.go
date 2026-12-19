package main

import (
	"bytes"
	"strings"
	"testing"
)

// The demo scenario from the design doc: seed 7, a 2/3 split, one crash.
// A single run prints its timeline and the summary.
func TestChaosSeed7PrintsTimeline(t *testing.T) {
	var out bytes.Buffer
	sum, err := chaosCmd([]string{"-data", fixturePath, "--seed", "7", "--partition", "2/3"}, &out)
	if err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	if len(sum.Runs) != 1 || sum.Lost != 0 || sum.RoundsP50 != 7 || sum.DivergentMax != 709 {
		t.Fatalf("summary %+v", sum)
	}
	for _, want := range []string{"seed 7 timeline:", "split {n4,n5} | {n1,n2,n3}", "crash n4",
		"divergent writes on {n1,n2,n3}", "heal, restart n4", "roots match on all 10 pairs after 7 rounds",
		"lost acknowledged writes: 0 of 564"} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("output lacks %q:\n%s", want, out.String())
		}
	}
}

// Several runs print one row per seed and percentiles, not timelines.
func TestChaosSeveralRunsSummarise(t *testing.T) {
	var out bytes.Buffer
	sum, err := chaosCmd([]string{"-data", fixturePath, "-seed", "1", "-runs", "3"}, &out)
	if err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	if len(sum.Runs) != 3 || sum.Lost != 0 || sum.NotConverged != 0 || sum.RoundsP99 < sum.RoundsP50 || sum.ConvergeP50 <= 0 {
		t.Fatalf("summary %+v", sum)
	}
	if strings.Contains(out.String(), "timeline") || !strings.Contains(out.String(), "3 runs: convergence p50") {
		t.Fatalf("output:\n%s", out.String())
	}
}

func TestChaosFlagErrors(t *testing.T) {
	var out bytes.Buffer
	for _, args := range [][]string{
		{"-data", fixturePath, "-partition", "2-3"},
		{"-data", fixturePath, "-partition", "2/2"},
		{"-data", fixturePath, "-w", "4"},
		{"-data", fixturePath, "-runs", "0"},
	} {
		if _, err := chaosCmd(args, &out); err == nil {
			t.Fatalf("%v: no error", args)
		}
	}
}
