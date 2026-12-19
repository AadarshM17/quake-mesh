package scenario

import (
	"reflect"
	"testing"

	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/replicate"
)

// normalise is checked on its own, without starting a cluster.
func TestNormaliseDefaults(t *testing.T) {
	cfg := Config{Events: make([]ingest.Event, 10)}
	if err := cfg.normalise(); err != nil {
		t.Fatal(err)
	}
	if cfg.Nodes != 5 || cfg.Quorum != replicate.DefaultConfig || cfg.Healthy != 2 || cfg.RoundEvery != 50 || cfg.MaxRounds != 200 {
		t.Fatalf("defaults: %+v", cfg)
	}

	set := Config{Nodes: 4, Quorum: replicate.Config{N: 2, W: 1, R: 1}, Healthy: 3, RoundEvery: 7, MaxRounds: 9,
		Split: []int{1, 3}, ReadQuorums: []int{1, 2}, Events: make([]ingest.Event, 10)}
	want := set
	if err := set.normalise(); err != nil || !reflect.DeepEqual(set, want) {
		t.Fatalf("explicit values changed: %+v %v", set, err)
	}
}

func TestNormaliseRejects(t *testing.T) {
	evs := make([]ingest.Event, 10)
	for name, c := range map[string]Config{
		"no events":        {},
		"too many healthy": {Events: evs, Healthy: 11},
		"read quorum 0":    {Events: evs, ReadQuorums: []int{0}},
		"read quorum > N":  {Events: evs, ReadQuorums: []int{4}},
		"split sum":        {Events: evs, Split: []int{2, 2}},
		"single group":     {Events: evs, Split: []int{5}},
		"empty group":      {Events: evs, Split: []int{0, 5}},
		"split vs 4 nodes": {Events: evs, Nodes: 4, Split: []int{2, 3}},
	} {
		if err := c.normalise(); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
	ok := Config{Events: evs, Nodes: 4, Split: []int{1, 1, 2}}
	if err := ok.normalise(); err != nil {
		t.Errorf("1/1/2 of 4 nodes: %v", err)
	}
}
