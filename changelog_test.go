package quakemesh

// These tests keep CHANGELOG.md in the Keep a Changelog shape and the README
// CI badge pointed at the workflow that runs on main.

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

const repoURL = "https://github.com/AadarshM17/quake-mesh"

func TestReadmeCIBadge(t *testing.T) {
	r := readFile(t, "README.md")
	badge := "[![ci](" + repoURL + "/actions/workflows/ci.yml/badge.svg?branch=main)](" +
		repoURL + "/actions/workflows/ci.yml?query=branch%3Amain)"
	lines := strings.Split(r, "\n")
	// The badge sits right under the title, before any prose.
	if len(lines) < 3 || lines[0] != "# quake-mesh" || lines[1] != "" || lines[2] != badge {
		t.Fatalf("README must start with the title and then the CI badge:\n%s", badge)
	}
	if _, err := os.Stat(".github/workflows/ci.yml"); err != nil {
		t.Fatalf("badge points at a workflow that does not exist: %v", err)
	}
	ci := readFile(t, ".github/workflows/ci.yml")
	for _, ev := range []string{"\n  push:", "\n  pull_request:"} {
		if !strings.Contains(ci, ev) {
			t.Errorf("ci.yml does not run on %q", strings.TrimSpace(ev))
		}
	}
}

var (
	versionHeading = regexp.MustCompile(`^## \[(\d+\.\d+\.\d+)\] - (\d{4}-\d{2}-\d{2})$`)
	sectionHeading = regexp.MustCompile(`^### (Added|Changed|Deprecated|Removed|Fixed|Security)$`)
	prLinkDef      = regexp.MustCompile(`^\[#(\d+)\]: (.*)$`)
)

func TestChangelogShape(t *testing.T) {
	c := readFile(t, "CHANGELOG.md")
	lines := strings.Split(c, "\n")
	if lines[0] != "# Changelog" {
		t.Fatalf("first line is %q, want # Changelog", lines[0])
	}
	if !strings.Contains(c, "https://keepachangelog.com/") {
		t.Error("CHANGELOG does not say it follows Keep a Changelog")
	}

	var level2 []string
	var versions []string
	for i, l := range lines {
		switch {
		case strings.HasPrefix(l, "## "):
			level2 = append(level2, l)
			if l == "## [Unreleased]" {
				continue
			}
			m := versionHeading.FindStringSubmatch(l)
			if m == nil {
				t.Errorf("line %d: version heading %q is not ## [x.y.z] - YYYY-MM-DD", i+1, l)
				continue
			}
			versions = append(versions, m[1])
		case strings.HasPrefix(l, "### "):
			if !sectionHeading.MatchString(l) {
				t.Errorf("line %d: %q is not a Keep a Changelog section", i+1, l)
			}
		case prLinkDef.MatchString(l):
			m := prLinkDef.FindStringSubmatch(l)
			if want := repoURL + "/pull/" + m[1]; m[2] != want {
				t.Errorf("line %d: [#%s] links to %s, want %s", i+1, m[1], m[2], want)
			}
		}
	}
	if len(level2) == 0 || level2[0] != "## [Unreleased]" {
		t.Errorf("the first version section must be ## [Unreleased], got %v", level2)
	}
	if strings.Count(c, "## [Unreleased]") != 1 {
		t.Error("CHANGELOG must have exactly one Unreleased section")
	}
	if len(versions) == 0 || versions[len(versions)-1] != "0.1.0" {
		t.Errorf("the oldest release must be 0.1.0 (the foundation), got %v", versions)
	}
	seen := map[string]bool{}
	for _, v := range versions {
		if seen[v] {
			t.Errorf("version %s appears twice", v)
		}
		seen[v] = true
	}
}

// TestChangelogV1 checks the v1.0.0 section exists, is newer than 0.1.0, and
// that every number its summary cites appears in the README, where Results
// gives the command behind it.
func TestChangelogV1(t *testing.T) {
	c := readFile(t, "CHANGELOG.md")
	i := strings.Index(c, "\n## [1.0.0] - ")
	if i < 0 {
		t.Fatal("CHANGELOG has no ## [1.0.0] heading")
	}
	if j := strings.Index(c, "\n## [0.1.0] - "); j < i {
		t.Error("1.0.0 must come before 0.1.0")
	}
	body := c[i+1:]
	body = body[strings.Index(body, "\n")+1:]
	summary := body[:strings.Index(body, "\n### ")]
	if strings.TrimSpace(summary) == "" {
		t.Fatal("1.0.0 has no summary paragraph")
	}
	r := readFile(t, "README.md")
	for _, n := range regexp.MustCompile(`\d[\d,.]*\d%?x?|\d%?x?`).FindAllString(strings.ReplaceAll(summary, "\n", " "), -1) {
		if n == "1.0.0" || n == "2024" {
			continue
		}
		if !strings.Contains(r, n) {
			t.Errorf("the 1.0.0 summary cites %s, which the README does not", n)
		}
	}
}
