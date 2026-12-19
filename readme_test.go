package quakemesh

// These tests keep the README's architecture section true of the code: the
// package table lists every package under internal/ and cmd/ exactly once,
// the mermaid diagram names every package, and every route the diagram and
// the route table mention is one internal/api registers.

import (
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
)

func readFile(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// architecture returns the README text from "## Architecture" to the next
// level-2 heading.
func architecture(t *testing.T) string {
	t.Helper()
	r := readFile(t, "README.md")
	i := strings.Index(r, "\n## Architecture\n")
	if i < 0 {
		t.Fatal("README has no ## Architecture section")
	}
	s := r[i+1:]
	if j := strings.Index(s[3:], "\n## "); j >= 0 {
		s = s[:j+3]
	}
	return s
}

// mermaid returns the first mermaid block of the architecture section.
func mermaid(t *testing.T, arch string) string {
	t.Helper()
	i := strings.Index(arch, "```mermaid\n")
	if i < 0 {
		t.Fatal("architecture section has no mermaid block")
	}
	s := arch[i+len("```mermaid\n"):]
	j := strings.Index(s, "```")
	if j < 0 {
		t.Fatal("unterminated mermaid block")
	}
	return s[:j]
}

// packages lists the directories under internal/ and cmd/ that hold
// non-test Go files, as "internal/x" and "cmd/y".
func packages(t *testing.T) []string {
	t.Helper()
	var out []string
	for _, root := range []string{"internal", "cmd"} {
		dirs, err := os.ReadDir(root)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range dirs {
			if !d.IsDir() {
				continue
			}
			files, _ := filepath.Glob(filepath.Join(root, d.Name(), "*.go"))
			for _, f := range files {
				if !strings.HasSuffix(f, "_test.go") {
					out = append(out, root+"/"+d.Name())
					break
				}
			}
		}
	}
	sort.Strings(out)
	if len(out) == 0 {
		t.Fatal("no packages found")
	}
	return out
}

// registeredRoutes reads the route table in internal/api/server.go and
// returns each "METHOD /path" with path parameters' braces removed.
func registeredRoutes(t *testing.T) map[string]bool {
	t.Helper()
	src := readFile(t, filepath.Join("internal", "api", "server.go"))
	re := regexp.MustCompile(`\{"((?:GET|PUT|POST|DELETE) /[^"]*)", s\.`)
	out := map[string]bool{}
	for _, m := range re.FindAllStringSubmatch(src, -1) {
		out[unbrace(m[1])] = true
	}
	if len(out) == 0 {
		t.Fatal("no routes found in internal/api/server.go")
	}
	return out
}

func unbrace(s string) string { return strings.NewReplacer("{", "", "}", "").Replace(s) }

func TestPackageTableListsEveryPackageOnce(t *testing.T) {
	arch := architecture(t)
	row := regexp.MustCompile("(?m)^\\| `((?:internal|cmd)/[a-z0-9]+)` \\|")
	count := map[string]int{}
	for _, m := range row.FindAllStringSubmatch(arch, -1) {
		count[m[1]]++
	}
	want := packages(t)
	for _, p := range want {
		if count[p] != 1 {
			t.Errorf("package table lists %s %d times, want 1", p, count[p])
		}
	}
	have := map[string]bool{}
	for _, p := range want {
		have[p] = true
	}
	for p := range count {
		if !have[p] {
			t.Errorf("package table lists %s, which does not exist", p)
		}
	}
}

func TestDiagramNamesEveryPackage(t *testing.T) {
	m := mermaid(t, architecture(t))
	for _, p := range packages(t) {
		name := p
		if strings.HasPrefix(p, "internal/") {
			// Internal packages appear as a node whose label starts with
			// the package name: X[name<br/>...].
			name = "[" + strings.TrimPrefix(p, "internal/") + "<br/>"
		}
		if !strings.Contains(m, name) {
			t.Errorf("mermaid diagram does not name %s (looked for %q)", p, name)
		}
	}
}

func TestDiagramRoutesAreRegistered(t *testing.T) {
	routes := registeredRoutes(t)
	m := mermaid(t, architecture(t))
	re := regexp.MustCompile(`(GET|PUT|POST|DELETE) (/[a-z/\-]+)`)
	found := re.FindAllStringSubmatch(m, -1)
	if len(found) == 0 {
		t.Fatal("diagram names no routes")
	}
	for _, f := range found {
		if !routes[f[1]+" "+f[2]] {
			t.Errorf("diagram shows %s %s, which internal/api does not register", f[1], f[2])
		}
	}
}

func TestRouteTableMatchesServer(t *testing.T) {
	routes := registeredRoutes(t)
	r := readFile(t, "README.md")
	row := regexp.MustCompile("(?m)^\\| `((?:GET|PUT|POST|DELETE) /[^`?]*)[^`]*` \\|")
	count := map[string]int{}
	for _, m := range row.FindAllStringSubmatch(r, -1) {
		count[unbrace(m[1])]++
	}
	for rt := range routes {
		if count[rt] != 1 {
			t.Errorf("route table lists %s %d times, want 1", rt, count[rt])
		}
	}
	for rt := range count {
		if !routes[rt] {
			t.Errorf("route table lists %s, which internal/api does not register", rt)
		}
	}
}

// section returns the README text under "## name" up to the next level-2
// heading, without the heading line.
func section(t *testing.T, readme, name string) string {
	t.Helper()
	h := "\n## " + name + "\n"
	i := strings.Index(readme, h)
	if i < 0 {
		t.Fatalf("README has no ## %s section", name)
	}
	s := readme[i+len(h):]
	if j := strings.Index(s, "\n## "); j >= 0 {
		s = s[:j]
	}
	return s
}

var number = regexp.MustCompile(`\d[\d,]*(?:\.\d+)?`)

func numbers(s string) map[string]bool {
	out := map[string]bool{}
	for _, n := range number.FindAllString(s, -1) {
		out[strings.TrimRight(n, ",")] = true
	}
	return out
}

// "What I learned" may only repeat measured results: every number in it must
// also appear in the Results section, where each comes with its command.
func TestWhatILearnedCitesOnlyMeasuredNumbers(t *testing.T) {
	r := readFile(t, "README.md")
	learned := section(t, r, "What I learned")
	results := numbers(section(t, r, "Results"))
	found := numbers(learned)
	if len(found) == 0 {
		t.Fatal("What I learned cites no measured numbers")
	}
	for n := range found {
		if !results[n] {
			t.Errorf("What I learned says %s, which the Results section does not", n)
		}
	}
	for _, topic := range []string{"Quorum overlap", "Convergence", "connection"} {
		if !strings.Contains(learned, topic) {
			t.Errorf("What I learned does not cover %q", topic)
		}
	}
}

func TestNextStepsFollowsWhatILearned(t *testing.T) {
	r := readFile(t, "README.md")
	next := section(t, r, "Next steps")
	if strings.Index(r, "\n## What I learned\n") > strings.Index(r, "\n## Next steps\n") {
		t.Error("Next steps comes before What I learned")
	}
	if strings.Count(next, "\n- ") < 3 {
		t.Errorf("Next steps lists %d items, want at least 3", strings.Count(next, "\n- "))
	}
}
