//go:build !race

package main

import (
	"bytes"
	"os"
	"regexp"
	"testing"
)

// The chaos run below drives gossip and quorum requests under wall-clock
// timeouts (250ms pings, 2s replica requests). Under the race detector on a
// shared CI runner a single run has taken over 10s, so, like the 50-seed
// run, this test is built without -race; CI runs it in the step without
// the race detector (go test ./cmd/quakectl -run Chaos).

// Times, which move from run to run: "0.075s", "0.183". The padding before
// them goes too: the timeline prints %7.3fs, so a step past 10s (a slow
// runner under the race detector) has one space fewer than at 0.075s.
var seconds = regexp.MustCompile(` *\d+\.\d{3}s?`)

// docs/quakectl-chaos.txt, the transcript behind docs/quakectl-chaos.png,
// is what quakectl chaos --seed 7 --partition 2/3 prints today, apart from
// the times.
func TestChaosScreenshotTranscript(t *testing.T) {
	raw, err := os.ReadFile("../../docs/quakectl-chaos.txt")
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if _, err := chaosCmd([]string{"-data", fixturePath, "--seed", "7", "--partition", "2/3"}, &out); err != nil {
		t.Fatal(err)
	}
	want := "$ quakectl chaos --seed 7 --partition 2/3\n" + out.String()
	norm := func(s string) string { return seconds.ReplaceAllString(s, "T") }
	if norm(string(raw)) != norm(want) {
		t.Fatalf("docs/quakectl-chaos.txt is out of date; rerun scripts/demo-screenshots.sh\ncommitted:\n%s\nnow:\n%s", raw, want)
	}
}
