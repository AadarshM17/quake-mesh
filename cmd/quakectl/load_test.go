package main

import (
	"bytes"
	"strings"
	"testing"
)

// One simulated hour of 1-minute polls by 5 nodes: the feed's request
// counter sees 60 GETs per polling node, so independent and tile-filtered
// polling cost 300 and feed-owned polling 60.
func TestLoadCountsUpstreamRequests(t *testing.T) {
	var out bytes.Buffer
	rep, err := loadCmd([]string{"-data", fixturePath, "-hours", "1", "-every", "1m"}, &out)
	if err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	ind, filt, own := rep.row(modeIndependent), rep.row(modeTileFiltered), rep.row(modeFeedOwned)
	if ind.Requests != 300 || filt.Requests != 300 || own.Requests != 60 || own.Pollers != 1 || ind.Pollers != 5 {
		t.Fatalf("requests %d/%d/%d, pollers %d/%d\n%s", ind.Requests, filt.Requests, own.Requests, ind.Pollers, own.Pollers, out.String())
	}
	for _, row := range rep.Rows {
		if row.ByStatus[200]+row.ByStatus[304] != row.Requests || row.ByStatus[200] == 0 || row.ByStatus[304] == 0 {
			t.Fatalf("%s: by status %v of %d", row.Mode, row.ByStatus, row.Requests)
		}
		if row.PerHour != float64(row.Requests) {
			t.Fatalf("%s: %.1f per hour for %d requests in one hour", row.Mode, row.PerHour, row.Requests)
		}
	}
	// Every strategy sees the same events; only independent pollers keep a
	// copy of each on every node.
	if ind.Distinct == 0 || filt.Distinct != ind.Distinct || own.Distinct != ind.Distinct || ind.Copies != 5*ind.Distinct ||
		filt.Copies != ind.Distinct || own.Copies != ind.Distinct {
		t.Fatalf("distinct %d/%d/%d copies %d/%d/%d", ind.Distinct, filt.Distinct, own.Distinct, ind.Copies, filt.Copies, own.Copies)
	}
	// The same 200 bodies reach each polling node, so tile filtering moves
	// as many events as independent polling; one owner moves about a fifth.
	if filt.Features != ind.Features || own.Features*4 > ind.Features || own.Features*6 < ind.Features {
		t.Fatalf("events transferred %d/%d/%d", ind.Features, filt.Features, own.Features)
	}
	if filt.Verified != filt.Distinct || own.Verified != own.Distinct || filt.Failed+own.Failed != 0 {
		t.Fatalf("verified %d/%d and %d/%d, failed %d+%d", filt.Verified, filt.Distinct, own.Verified, own.Distinct, filt.Failed, own.Failed)
	}
	if !strings.Contains(out.String(), "independent / feed-owned: 5.00x requests per hour") {
		t.Fatalf("output:\n%s", out.String())
	}
}

func TestLoadRejectsBadFlags(t *testing.T) {
	var out bytes.Buffer
	if _, err := loadCmd([]string{"-data", fixturePath, "-hours", "0"}, &out); err == nil {
		t.Fatal("want an error for -hours 0")
	}
	if _, err := loadCmd([]string{"-data", fixturePath, "-start", "yesterday"}, &out); err == nil {
		t.Fatal("want an error for a bad -start")
	}
}
