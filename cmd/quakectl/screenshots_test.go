package main

import (
	"bytes"
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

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

// docs/quakectl-top.txt holds two frames of quakectl top from the replay:
// with n5 stopped after 750 of the 1,000 events, n5 is down and owed
// writes and its four pairs cannot be compared; after it restarts and the
// replay ends, every node is alive with no lag, every pair agrees and the
// nodes hold 3 copies of each of the 1,000 events.
func TestTopScreenshotTranscript(t *testing.T) {
	raw, err := os.ReadFile("../../docs/quakectl-top.txt")
	if err != nil {
		t.Fatal(err)
	}
	frames := strings.Split(string(raw), "quake-mesh top  ")
	if len(frames) != 3 {
		t.Fatalf("want 2 frames, got %d", len(frames)-1)
	}
	row := regexp.MustCompile(`(?m)^  (n\d)\s+(\w+)\s+([\d,-]+)\s+(\d+)  http`)
	type node struct {
		state  string
		events int
		lag    int
	}
	parse := func(frame string) map[string]node {
		nodes := map[string]node{}
		for _, m := range row.FindAllStringSubmatch(frame, -1) {
			ev, _ := strconv.Atoi(strings.ReplaceAll(m[3], ",", ""))
			lag, _ := strconv.Atoi(m[4])
			nodes[m[1]] = node{m[2], ev, lag}
		}
		if len(nodes) != 5 {
			t.Fatalf("want 5 node rows, got %v in\n%s", nodes, frame)
		}
		return nodes
	}

	during := parse(frames[1])
	if !strings.Contains(frames[0], "replay events 501-750 of 1000") {
		t.Fatalf("first frame is not after event 750:\n%s", frames[0])
	}
	if n5 := during["n5"]; n5.state == "alive" || n5.lag == 0 {
		t.Fatalf("n5 with its container stopped: %+v", n5)
	}
	if !strings.Contains(frames[1], "MERKLE  6/10 pairs agree; no answer: n1-n5 n2-n5 n3-n5 n4-n5") {
		t.Fatalf("first frame footer:\n%s", frames[1])
	}

	after := parse(frames[2])
	if !strings.Contains(frames[1], "replay events 751-1000 of 1000") {
		t.Fatalf("second frame is not after the replay:\n%s", frames[1])
	}
	copies := 0
	for id, n := range after {
		if n.state != "alive" || n.lag != 0 {
			t.Fatalf("%s after the restart: %+v", id, n)
		}
		copies += n.events
	}
	if copies != 3*1000 {
		t.Fatalf("copies after the replay: %d, want 3000", copies)
	}
	if !strings.Contains(frames[2], "MERKLE  10/10 pairs agree\n") {
		t.Fatalf("second frame footer:\n%s", frames[2])
	}
}
