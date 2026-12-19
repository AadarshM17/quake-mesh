package main

import (
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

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
