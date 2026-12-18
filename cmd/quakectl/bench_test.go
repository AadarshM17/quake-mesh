package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestBenchRunsAndReportsBothOperations(t *testing.T) {
	var out bytes.Buffer
	res, err := benchCmd([]string{"-data", fixturePath, "-rounds", "1", "-workers", "4"}, &out)
	if err != nil {
		t.Fatal(err)
	}
	if len(res) != 2 || res[0].Op != "quorum write" || res[1].Op != "quorum read" {
		t.Fatalf("results %+v", res)
	}
	for _, b := range res {
		if b.Ops != 1000 || b.Failed != 0 || len(b.Latencies) != 1000 || b.throughput() <= 0 {
			t.Fatalf("%s: ops=%d failed=%d samples=%d", b.Op, b.Ops, b.Failed, len(b.Latencies))
		}
	}
	if !strings.Contains(out.String(), "p99") {
		t.Fatalf("output:\n%s", out.String())
	}
}
