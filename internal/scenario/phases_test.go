package scenario

import (
	"reflect"
	"testing"

	"github.com/AadarshM17/quake-mesh/internal/chaos"
)

// writeSide needs only the groups and the crash state, so it is checked
// without a cluster.
func TestWriteSideTakesTurnsAndSkipsACrashedSide(t *testing.T) {
	s := &sim{ids: []string{"n1", "n2", "n3"}, net: chaos.New(nil, chaos.Options{}),
		groups: [][]string{{"n1"}, {"n2", "n3"}}}
	check := func(i, wantSide int, wantLive []string) {
		t.Helper()
		side, live := s.writeSide(i)
		if side != wantSide || !reflect.DeepEqual(live, wantLive) {
			t.Fatalf("write %d: side %d live %v, want %d %v", i, side, live, wantSide, wantLive)
		}
	}
	check(0, 0, []string{"n1"})
	check(1, 1, []string{"n2", "n3"})
	check(2, 0, []string{"n1"})

	s.net.Crash("n1") // side 0 has nobody left: its turns go to side 1
	check(2, 1, []string{"n2", "n3"})
	s.net.Crash("n3")
	check(3, 1, []string{"n2"})

	s.groups = nil // no partition: every live node, no side
	check(0, -1, []string{"n2"})
}
