package stats

import (
	"testing"
	"time"
)

func ms(vs ...int) []time.Duration {
	out := make([]time.Duration, len(vs))
	for i, v := range vs {
		out[i] = time.Duration(v) * time.Millisecond
	}
	return out
}

func TestPercentileNearestRank(t *testing.T) {
	// 1..10 ms, unsorted on purpose.
	ds := ms(7, 3, 10, 1, 9, 2, 8, 4, 6, 5)
	cases := map[float64]int{0: 1, 10: 1, 50: 5, 90: 9, 99: 10, 100: 10}
	for p, want := range cases {
		if got := Percentile(ds, p); got != time.Duration(want)*time.Millisecond {
			t.Errorf("p%v = %v, want %dms", p, got, want)
		}
	}
	if ds[0] != 7*time.Millisecond {
		t.Fatal("input was modified")
	}
	if Percentile(nil, 50) != 0 {
		t.Fatal("empty input")
	}
}

func TestMean(t *testing.T) {
	if got := Mean(ms(1, 2, 6)); got != 3*time.Millisecond {
		t.Fatalf("mean = %v", got)
	}
	if Mean(nil) != 0 {
		t.Fatal("empty input")
	}
}

func TestPercentileInt(t *testing.T) {
	xs := []int{7, 3, 10, 1, 9, 2, 8, 4, 6, 5}
	for p, want := range map[float64]int{50: 5, 99: 10, 0: 1} {
		if got := PercentileInt(xs, p); got != want {
			t.Errorf("p%v = %d, want %d", p, got, want)
		}
	}
	if PercentileInt(nil, 50) != 0 {
		t.Error("empty slice must give 0")
	}
}
