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
		"lost acknowledged writes: 0 of 564", "reads during the split",
		"1     2 nodes {n4,n5}   564       381        67.6    124                 32.5",
		"2  3 nodes {n1,n2,n3}   564       425        75.4      0                  0.0"} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("output lacks %q:\n%s", want, out.String())
		}
	}
	if len(sum.Reads) != 2 || sum.Reads[0].R != 1 || sum.Reads[1].R != 2 || sum.Reads[1].All.Stale != 0 {
		t.Fatalf("reads %+v", sum.Reads)
	}
}

// The reads table of several runs is the sum of every run's probe, per side.
func TestChaosReadsSumOverRuns(t *testing.T) {
	var out bytes.Buffer
	sum, err := chaosCmd([]string{"-data", fixturePath, "-seed", "1", "-runs", "2", "-reads", "1"}, &out)
	if err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	if len(sum.Reads) != 1 || sum.Reads[0].R != 1 {
		t.Fatalf("reads %+v", sum.Reads)
	}
	for g := range sum.Reads[0].Sides {
		got, want := sum.Reads[0].Sides[g], sum.Runs[0].Reads[0].Sides[g]
		want.Merge(sum.Runs[1].Reads[0].Sides[g])
		if got != want || got.GETs != sum.Acked {
			t.Fatalf("side %d: %+v, want %+v over %d acked", g, got, want, sum.Acked)
		}
	}
	if !strings.Contains(out.String(), "2 nodes") || strings.Contains(out.String(), "2 nodes {") {
		t.Fatalf("output:\n%s", out.String())
	}
}

func TestChaosReadsOff(t *testing.T) {
	var out bytes.Buffer
	sum, err := chaosCmd([]string{"-data", fixturePath, "-reads", "none"}, &out)
	if err != nil || len(sum.Reads) != 0 || strings.Contains(out.String(), "reads during the split") {
		t.Fatalf("err %v reads %+v", err, sum.Reads)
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
		{"-data", fixturePath, "-reads", "4"},
		{"-data", fixturePath, "-reads", "1;2"},
	} {
		if _, err := chaosCmd(args, &out); err == nil {
			t.Fatalf("%v: no error", args)
		}
	}
}
