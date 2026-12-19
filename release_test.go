package quakemesh

// These tests keep the release path working: the tag-triggered workflow
// builds both commands for linux, darwin and windows through
// scripts/release.sh, the script stamps the version into binaries that run,
// and the release notes come from the CHANGELOG section of the tag's version.

import (
	"archive/tar"
	"compress/gzip"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestReleaseWorkflowRunsOnTags(t *testing.T) {
	w := readFile(t, ".github/workflows/release.yml")
	for _, want := range []string{
		"\n  push:\n    tags:\n      - \"v*\"\n",
		"contents: write",
		"scripts/release-notes.sh \"$GITHUB_REF_NAME\"",
		"scripts/release.sh \"$GITHUB_REF_NAME\"",
		"go test -race",
		"gh release create",
		"--prerelease",
	} {
		if !strings.Contains(w, want) {
			t.Errorf("release.yml does not contain %q", want)
		}
	}
	if strings.Contains(w, "pull_request") {
		t.Error("release.yml must not run on pull requests")
	}
	s := readFile(t, "scripts/release.sh")
	for _, target := range []string{"linux/amd64", "linux/arm64", "darwin/amd64", "darwin/arm64", "windows/amd64", "windows/arm64"} {
		if !strings.Contains(s, target) {
			t.Errorf("release.sh does not build %s", target)
		}
	}
	for _, cmd := range []string{"quakectl", "fetchusgs"} {
		if !strings.Contains(s, cmd) {
			t.Errorf("release.sh does not build %s", cmd)
		}
	}
}

func needBash(t *testing.T) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("release scripts need bash")
	}
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not found")
	}
}

// TestReleaseScriptBuildsVersionedBinaries runs scripts/release.sh for the
// host target and runs the archived binaries.
func TestReleaseScriptBuildsVersionedBinaries(t *testing.T) {
	needBash(t)
	if testing.Short() {
		t.Skip("builds both commands")
	}
	dist := t.TempDir()
	target := runtime.GOOS + "/" + runtime.GOARCH
	cmd := exec.Command("bash", "scripts/release.sh", "v0.0.0-test")
	cmd.Env = append(os.Environ(), "TARGETS="+target, "DIST="+dist)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("release.sh: %v\n%s", err, out)
	}
	name := "quake-mesh_v0.0.0-test_" + runtime.GOOS + "_" + runtime.GOARCH
	sums := readFile(t, filepath.Join(dist, "SHA256SUMS"))
	if !strings.Contains(sums, name+".") {
		t.Fatalf("SHA256SUMS does not list %s:\n%s", name, sums)
	}
	if runtime.GOOS == "windows" {
		return
	}
	bin := filepath.Join(t.TempDir(), "bin")
	untar(t, filepath.Join(dist, name+".tar.gz"), bin)
	for _, c := range []struct{ cmd, flag string }{{"quakectl", "version"}, {"fetchusgs", "-version"}} {
		out, err := exec.Command(filepath.Join(bin, name, c.cmd), c.flag).CombinedOutput()
		if err != nil {
			t.Fatalf("%s %s: %v\n%s", c.cmd, c.flag, err, out)
		}
		if got, want := strings.TrimSpace(string(out)), c.cmd+" v0.0.0-test"; got != want {
			t.Errorf("%s %s printed %q, want %q", c.cmd, c.flag, got, want)
		}
	}
	for _, f := range []string{"README.md", "CHANGELOG.md", "testdata/usgs_2024-01_m2.5_first1000.geojson"} {
		if _, err := os.Stat(filepath.Join(bin, name, f)); err != nil {
			t.Errorf("archive lacks %s", f)
		}
	}
	// The default -data path resolves inside the unpacked directory.
	run := exec.Command("./quakectl", "run")
	run.Dir = filepath.Join(bin, name)
	out, err := run.CombinedOutput()
	if err != nil {
		t.Fatalf("quakectl run from the archive: %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "verify:  1000/1000 quorum reads returned the replayed revision") {
		t.Errorf("quakectl run from the archive did not verify 1000/1000:\n%s", out)
	}
}

func TestReleaseScriptRejectsBadVersion(t *testing.T) {
	needBash(t)
	cmd := exec.Command("bash", "scripts/release.sh", "1.0")
	cmd.Env = append(os.Environ(), "DIST="+t.TempDir())
	if err := cmd.Run(); err == nil {
		t.Fatal("release.sh accepted version 1.0")
	}
}

func untar(t *testing.T, archive, dir string) {
	t.Helper()
	f, err := os.Open(archive)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	tr := tar.NewReader(zr)
	for {
		h, err := tr.Next()
		if err == io.EOF {
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		p := filepath.Join(dir, filepath.FromSlash(h.Name))
		if h.Typeflag == tar.TypeDir {
			if err := os.MkdirAll(p, 0o755); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		out, err := os.OpenFile(p, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, os.FileMode(h.Mode)&0o777)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.Copy(out, tr); err != nil {
			t.Fatal(err)
		}
		out.Close()
	}
}

// TestReleaseNotes checks that notes come from the version's CHANGELOG
// section (a pre-release tag uses its base version) and that a version
// without a section fails, so a tag cannot publish empty notes.
func TestReleaseNotes(t *testing.T) {
	needBash(t)
	notes := func(tag string) (string, error) {
		out, err := exec.Command("bash", "scripts/release-notes.sh", tag).Output()
		return string(out), err
	}
	got, err := notes("v0.1.0")
	if err != nil {
		t.Fatalf("notes for v0.1.0: %v", err)
	}
	if !strings.Contains(got, "`cmd/fetchusgs`") || strings.Contains(got, "## [") || strings.Contains(got, "]: https://") {
		t.Errorf("notes for v0.1.0 are not the body of its section:\n%s", got)
	}
	if _, err := notes("v9.9.9"); err == nil {
		t.Error("notes for v9.9.9 (no CHANGELOG section) did not fail")
	}
	if pre, err := notes("v0.1.0-rc.1"); err != nil || pre != got {
		t.Errorf("pre-release notes differ from the base version's: %v", err)
	}
}
