package chaos

import (
	"fmt"
	"math/rand"
	"sort"
	"strings"
)

// StepKind is a node-level fault.
type StepKind string

// Step kinds.
const (
	StepPartition StepKind = "partition"
	StepHeal      StepKind = "heal"
	StepCrash     StepKind = "crash"
	StepRestart   StepKind = "restart"
)

// Step is one entry of a fault schedule.
type Step struct {
	Kind   StepKind
	Groups [][]string // for partition
	Node   string     // for crash and restart
}

func (s Step) String() string {
	switch s.Kind {
	case StepPartition:
		parts := make([]string, len(s.Groups))
		for i, g := range s.Groups {
			parts[i] = "{" + strings.Join(g, ",") + "}"
		}
		return "partition " + strings.Join(parts, " | ")
	case StepCrash, StepRestart:
		return string(s.Kind) + " " + s.Node
	default:
		return string(s.Kind)
	}
}

// Apply performs one step on the Net.
func (n *Net) Apply(s Step) {
	switch s.Kind {
	case StepPartition:
		n.Partition(s.Groups...)
	case StepHeal:
		n.Heal()
	case StepCrash:
		n.Crash(s.Node)
	case StepRestart:
		n.Restart(s.Node)
	}
}

// RandomSchedule builds a sequence of steps from seed. It keeps the
// schedule sensible: it heals only an existing partition, restarts only a
// crashed node, never has more than one partition at a time, and keeps a
// majority of nodes running. The same seed and nodes give the same schedule.
func RandomSchedule(seed int64, nodes []string, steps int) []Step {
	rng := rand.New(rand.NewSource(seed))
	nodes = append([]string(nil), nodes...)
	sort.Strings(nodes)
	crashed := map[string]bool{}
	partitioned := false
	var out []Step
	for len(out) < steps {
		var up, down []string
		for _, id := range nodes {
			if crashed[id] {
				down = append(down, id)
			} else {
				up = append(up, id)
			}
		}
		var options []StepKind
		if partitioned {
			options = append(options, StepHeal)
		} else if len(nodes) >= 2 {
			options = append(options, StepPartition)
		}
		if len(down)+1 <= (len(nodes)-1)/2 {
			options = append(options, StepCrash)
		}
		if len(down) > 0 {
			options = append(options, StepRestart)
		}
		if len(options) == 0 {
			break
		}
		switch k := options[rng.Intn(len(options))]; k {
		case StepPartition:
			perm := rng.Perm(len(nodes))
			cut := 1 + rng.Intn(len(nodes)-1)
			a, b := make([]string, 0, cut), make([]string, 0, len(nodes)-cut)
			for i, p := range perm {
				if i < cut {
					a = append(a, nodes[p])
				} else {
					b = append(b, nodes[p])
				}
			}
			sort.Strings(a)
			sort.Strings(b)
			out = append(out, Step{Kind: k, Groups: [][]string{a, b}})
			partitioned = true
		case StepHeal:
			out = append(out, Step{Kind: k})
			partitioned = false
		case StepCrash:
			id := up[rng.Intn(len(up))]
			crashed[id] = true
			out = append(out, Step{Kind: k, Node: id})
		case StepRestart:
			id := down[rng.Intn(len(down))]
			delete(crashed, id)
			out = append(out, Step{Kind: k, Node: id})
		default:
			panic(fmt.Sprintf("unknown step %q", k))
		}
	}
	return out
}
